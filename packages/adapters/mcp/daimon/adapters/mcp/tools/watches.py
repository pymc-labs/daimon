"""Owner-bound watch management. Secrets travel only in a private owner DM.

Enrollment: every create, resume, edit and signing-key rotation requires a
verified attended owner origin and server-side proof of that owner's card
approval for that exact tool via session_card_gap before any mutation or secret
delivery. Backend or session gating alone is not proof. A backend without
tool_confirmation, an ungated session or an unreadable proof refuses enrollment.
"""

from __future__ import annotations

import asyncio
import secrets
import uuid
from datetime import UTC, datetime, timedelta
from typing import Literal, cast
from urllib.parse import urlsplit

import discord
from daimon.adapters.mcp import watch_polling as polling
from daimon.adapters.mcp.auth.resolver import AuthIdentity
from daimon.adapters.mcp.confirmed_call import card_satisfied
from daimon.adapters.mcp.runtime import McpRuntime
from daimon.adapters.mcp.tools import _session_gate
from daimon.adapters.mcp.tools._channel_policy import require_dm_grant, require_dm_recipient_allowed
from daimon.adapters.mcp.tools._ctx import _auth  # pyright: ignore[reportPrivateUsage]
from daimon.adapters.mcp.tools.artifacts import create_page_watch
from daimon.adapters.mcp.tools.discord._client import (
    _require_bot_token,  # pyright: ignore[reportPrivateUsage]
    rest_client,
)
from daimon.adapters.mcp.tools.setup_target import (
    get_web_turn_origin,
    refuse_helper,
    require_turn_origin,
)
from daimon.adapters.mcp.watch_polling import (
    CredentialMissing,
    PollAccessRevoked,
    SourceRefused,
    attached_server,
    authorize_poll,
    listed_read_tool,
    operator_denied,
)
from daimon.core import channel_backend
from daimon.core.agent_servers import reached_by, usable_by
from daimon.core.artifact_pages.events import describe_where
from daimon.core.call_place import of_turn
from daimon.core.config import Settings, env_dm_policy, load_watches_settings
from daimon.core.confirmation import watch_card_skipped
from daimon.core.connections import standing
from daimon.core.continuity.continuation import ContinuationRequest
from daimon.core.continuity.poll_tools import (
    PAGE_DATA_TOOL,
    SourceChanged,
    catalogue_digest,
    require_listed,
    validate_mcp_poll,
)
from daimon.core.dm_access import member_roles, roles_by_membership
from daimon.core.features.registry import FEATURES
from daimon.core.features.snapshot import FeaturePlace, feature_in
from daimon.core.features.surface import ask_to_turn_on
from daimon.core.mcp_identity import RelayBinding
from daimon.core.mcp_server_url import ascii_mcp_url, same_ascii_mcp_url
from daimon.core.mcp_tool_call import McpCallError
from daimon.core.membership_subject import resolve_subject
from daimon.core.mux_backend import resource_scope
from daimon.core.mux_compat import retrieve_agent
from daimon.core.stores import (
    artifact_pages,
    connection_consents,
    mux_state,
    turn_origins,
    watches,
    web_people,
)
from daimon.core.stores.direct_messages import DM_SCOPE_PREFIX, dm_enabled
from daimon.core.stores.domain import (
    CHAT_PLATFORMS,
    ChatPlatform,
    TurnOriginRow,
    WatchDelivery,
    WatchRow,
)
from daimon.core.tool_safety import DAIMON_SERVER_NAME
from daimon.core.web_identity import linked_identity
from fastmcp import Context, FastMCP
from fastmcp.exceptions import ToolError
from mux.contracts.config import BackendConfig, resolve_default
from mux.contracts.ids import ChannelRef, ThreadRef
from mux.contracts.profile import SUPPORTED
from mux.profiles import get_profile
from mux.state.lease import Slot
from pydantic import BaseModel, JsonValue, TypeAdapter
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker


class WatchSummary(BaseModel):
    watch_id: uuid.UUID
    source: str
    status: str
    reason: str | None
    thread_id: str
    parent_channel_id: str
    agent_id: str
    # None for a permanent watch.
    expires_at: datetime | None
    key_id: str | None = None
    source_host: str | None = None
    delivery: WatchDelivery = "thread"
    permanent: bool = False
    max_turns_per_day: int = watches.DEFAULT_WATCH_CAP
    revision: int = 0
    # A page watch's event filter in plain words.
    where: str | None = None


def summary(row: WatchRow, *, key_id: str | None = None) -> WatchSummary:
    reason = row.source_state.get("reason")
    server_url = row.source_state.get("server_url") if row.source == "mcp_poll" else None
    return WatchSummary(
        watch_id=row.id,
        source=row.source,
        status=row.status,
        reason=str(reason) if reason else None,
        thread_id=row.thread_id,
        parent_channel_id=row.parent_channel_id,
        agent_id=row.agent_id,
        expires_at=row.expires_at,
        key_id=key_id,
        source_host=urlsplit(str(server_url)).hostname if server_url else None,
        delivery=row.delivery,
        permanent=row.expires_at is None,
        max_turns_per_day=row.max_turns_per_day,
        revision=row.revision,
        where=describe_where(row.source_state.get("where")),
    )


class WatchListEntry(WatchSummary):
    """One listed watch: who owns it and how it is doing. No instructions, keys or evidence."""

    owner: str
    owner_id: str
    source_tool: str | None
    destination: str
    fires_today: int
    last_fired_at: datetime | None
    errors: int
    retry_after: datetime | None


#: How a listed watch names where it reports.
DESTINATIONS: dict[WatchDelivery, str] = {
    "thread": "{platform} thread",
    "dm": "owner's DM",
    "new_thread": "new {platform} thread each time",
}

#: A watch owner with no stored name on this platform.
OWNER_UNNAMED = "another member"


async def list_watches_impl(
    runtime: McpRuntime, auth: AuthIdentity, *, scope: Literal["mine", "all"] = "mine"
) -> list[WatchListEntry]:
    from daimon.core.stores.platform_names import get_user_names

    if scope == "all" and not await fresh_admin(runtime, auth):
        raise ToolError("Only an admin can see every watch. Ask an admin or an owner.")
    async with runtime.session_factory() as db:
        listed = await watches.list_tenant_watches(
            db,
            tenant_id=auth.tenant_id,
            now=datetime.now(UTC),
            owner_account_id=auth.account_id if scope == "mine" else None,
        )
        names: dict[tuple[str, str], str | None] = {}
        for platform in {item.watch.platform for item in listed}:
            found = await get_user_names(
                db,
                tenant_id=auth.tenant_id,
                platform=platform,
                user_ids={
                    item.watch.owner_external_id
                    for item in listed
                    if item.watch.platform == platform
                },
            )
            names.update({(platform, user): name.label for user, name in found.items()})
    return [list_entry(item, auth=auth, names=names) for item in listed]


def list_entry(
    item: watches.WatchActivity,
    *,
    auth: AuthIdentity,
    names: dict[tuple[str, str], str | None],
) -> WatchListEntry:
    row = item.watch
    tool = row.source_state.get("tool")
    if row.owner_account_id == auth.account_id:
        owner = "you"
    else:
        owner = names.get((row.platform, row.owner_external_id)) or OWNER_UNNAMED
    return WatchListEntry(
        **summary(row).model_dump(),
        owner=owner,
        owner_id=row.owner_external_id,
        source_tool=str(tool) if tool else None,
        destination=DESTINATIONS[row.delivery].format(platform=row.platform),
        fires_today=item.fires_today,
        last_fired_at=item.last_fired_at,
        errors=row.consecutive_errors,
        retry_after=row.backoff_until,
    )


async def private_owner_message(
    runtime: McpRuntime, auth: AuthIdentity, watch: WatchRow, *, content: str
) -> None:
    """DM a secret to the owner. Never return it in an MCP result or post it in a conversation."""
    policy = env_dm_policy(runtime.settings.direct_message_policies, watch.tenant_id)
    if not policy.allows(watch.owner_external_id):
        raise ToolError("Private owner delivery is disabled")
    await require_dm_recipient_allowed(runtime, auth, recipient_id=watch.owner_external_id)
    async with rest_client(_require_bot_token(runtime)) as client:
        # Guild membership is fetched live for the owner.
        if auth.external_id is None:
            raise ToolError("Missing team")
        guild = await client.fetch_guild(int(auth.external_id))
        member = await guild.fetch_member(int(watch.owner_external_id))
        if member.bot:
            raise ToolError("Watch secrets require a human owner")
        await require_dm_grant(
            runtime,
            auth,
            recipient_id=watch.owner_external_id,
            groups=member_roles(str(role.id) for role in member.roles),
        )
        dm = await member.create_dm()
        await dm.send(content, allowed_mentions=discord.AllowedMentions.none())


async def private_key_delivery(
    runtime: McpRuntime,
    auth: AuthIdentity,
    watch: WatchRow,
    *,
    key_id: str,
    key: str,
) -> None:
    await private_owner_message(
        runtime,
        auth,
        watch,
        content=(
            f"Page signing key for watch {watch.id}, page {watch.page_id}:\n"
            f"key_id={key_id}\nkey={key}\n"
            "Install it privately on the page host and sidecar. This key is shown once."
        ),
    )


async def _in_attended_turn(runtime: McpRuntime, auth: AuthIdentity) -> bool:
    """Whether a person started and is in the calling turn: a watch, routine or ask turn has
    no one there, however admin its token's owner, and a page's ask turn is attended but not
    started by a person. A web turn's origin is under `web`."""
    if auth.chat_session_id is None:
        return False
    async with runtime.session_factory() as db:
        for platform in {auth.platform or "web", "web"}:
            origin = await turn_origins.get_session_origin(
                db,
                tenant_id=auth.tenant_id,
                account_id=auth.account_id,
                platform=platform,
                chat_session_id=auth.chat_session_id,
                now=datetime.now(UTC),
            )
            if origin is not None:
                return origin.attended and origin.human_invocation is True
    return False


async def fresh_admin(runtime: McpRuntime, auth: AuthIdentity) -> bool:
    """An admin now: Discord looks it up afresh; web, Slack and Teams take the token's
    admin claim, but only in a turn a person is attending."""
    if not auth.admin_for():
        return False
    if auth.platform in ("web", "slack", "teams"):
        return await _in_attended_turn(runtime, auth)
    if auth.platform != "discord" or auth.platform_user_id is None:
        return False
    subject = await resolve_subject(
        runtime.session_factory,
        runtime.membership_resolver,
        tenant_id=auth.tenant_id,
        user_id=auth.platform_user_id,
        require_fresh=True,
    )
    return subject.verified_membership is True and subject.is_admin


async def require_attended_owner(
    runtime: McpRuntime, auth: AuthIdentity, origin_context_id: str | None, *, tool_name: str
) -> TurnOriginRow:
    if origin_context_id is None:
        raise ToolError("An active reply from the owner is required")
    web = await get_web_turn_origin(runtime, auth, origin_context_id)
    origin = refuse_helper(
        web if web is not None else await require_turn_origin(runtime, auth, origin_context_id)
    )
    chat = auth.platform in CHAT_PLATFORMS and auth.platform_user_id is not None
    if not origin.attended or (origin.platform != "web" and not chat):
        raise ToolError("An attended owner conversation is required")
    try:
        slot = Slot(
            thread=ThreadRef(
                channel=ChannelRef(
                    tenant_id=str(auth.tenant_id),
                    platform=origin.platform,
                    channel_id=origin.parent_channel_id,
                ),
                thread_id=origin.thread_id,
            ),
            account_id=str(auth.account_id),
        )
        async with runtime.session_factory() as db:
            # Admission prefers the shared slot on ever-shared threads. Check
            # both slots: neither history may supply an unsupported enrollment.
            for candidate in (Slot(thread=slot.thread), slot):
                binding = await mux_state.get_binding(db, candidate, read_persisted=True)
                if binding is None:
                    continue
                if (
                    binding.thread != candidate.thread
                    or binding.legacy_account_id != candidate.account_id
                ):
                    raise ToolError("The model provider differs from the owner's selection")
                retained, _, _ = await channel_backend.resolve_turn_backend(
                    db,
                    slot.thread.channel,
                    None,
                    enabled=True,
                    retained_revision=binding.config_revision,
                )
                if binding.config_revision == 0:
                    resolved = resolve_default(BackendConfig())
                else:
                    if (
                        retained is None
                        or retained.channel != slot.thread.channel
                        or retained.local != binding.config_revision
                    ):
                        raise ToolError("The model provider's settings changed; try again")
                    resolved = retained
                if (resolved.backend, resolved.profile) != (binding.provider, binding.profile):
                    raise ToolError("The model provider's settings changed; try again")
                if get_profile(resolved.profile).support_for("tool_confirmation") not in SUPPORTED:
                    raise ToolError("The model provider cannot verify the owner's approval")
        gap = await _session_gate.session_card_gap(runtime, auth, origin, tool_name=tool_name)
    except Exception:
        # Unsupported backends and unreadable proofs cannot authorize enrollment.
        raise ToolError("Owner card approval cannot be verified on this backend/session") from None
    if gap is not None:
        raise ToolError("Owner card approval is required; this backend/session cannot prove it")
    return origin


async def owner_principal(
    runtime: McpRuntime, auth: AuthIdentity, origin: TurnOriginRow
) -> tuple[ChatPlatform | None, str]:
    """`(principal platform, user id)` a watch made at `origin` runs as: the caller's own
    chat id, or on the web the person's linked chat id (None: their own web id). A web
    visitor is no member, so never owns a watch."""
    if origin.platform != "web":
        assert auth.platform_user_id is not None
        return None, auth.platform_user_id
    async with runtime.session_factory() as db:
        person = await web_people.get_person_for_account(
            db, tenant_id=auth.tenant_id, account_id=auth.account_id
        )
        if person is None or person.kind == "visitor":
            raise ToolError("Only members of this team can make a watch.")
        platform, external_id = await linked_identity(db, person)
    return None if platform == "web" else cast(ChatPlatform, platform), external_id


async def require_delivery_allowed(
    runtime: McpRuntime,
    auth: AuthIdentity,
    origin: TurnOriginRow | WatchRow,
    delivery: WatchDelivery,
) -> None:
    """The owner can get this watch's reports where `delivery` says, checked before saving.

    `origin` is the place the watch is made: this conversation, or for an edit
    the watch's own thread.

    A DM always goes to the owner, never anyone else. A new thread is refused when
    the watch is made in a private thread, so private talk never moves into a
    channel others can read.
    """
    if delivery == "thread":
        return
    if origin.platform == "web" and delivery == "new_thread":
        return  # a new chat of the owner's own, as private as this one
    if origin.platform != "discord" or auth.platform_user_id is None:
        raise ToolError("Watches here can only report in this thread. Leave delivery as thread.")
    if origin.thread_id.startswith(DM_SCOPE_PREFIX):
        raise ToolError("A watch made in a DM reports in that DM. Leave delivery as thread.")
    if delivery == "dm":
        policy = env_dm_policy(runtime.settings.direct_message_policies, auth.tenant_id)
        async with runtime.session_factory() as db:
            enabled = await dm_enabled(db, tenant_id=auth.tenant_id)
        if not enabled or not policy.allows(auth.platform_user_id):
            raise ToolError("Daimon cannot DM you here. Ask an admin or an owner.")
        await require_dm_recipient_allowed(runtime, auth, recipient_id=auth.platform_user_id)
        if auth.external_id is None:
            raise ToolError("Missing team")
        await require_dm_grant(
            runtime,
            auth,
            recipient_id=auth.platform_user_id,
            groups=roles_by_membership(
                runtime.membership_resolver, tenant_id=auth.tenant_id, guild_id=auth.external_id
            ),
        )
        return
    async with rest_client(_require_bot_token(runtime)) as client:
        try:
            thread = await client.fetch_channel(int(origin.thread_id))
            parent = await client.fetch_channel(int(origin.parent_channel_id))
        except (discord.HTTPException, ValueError):
            raise ToolError("Could not check this channel. Try again later.") from None
    if not isinstance(thread, discord.Thread) or str(thread.parent_id) != origin.parent_channel_id:
        raise ToolError("New threads can only be started from a thread. Leave delivery as thread.")
    if thread.type is discord.ChannelType.private_thread:
        raise ToolError(
            "This is a private thread, so its reports stay here. Leave delivery as thread."
        )
    if not isinstance(parent, discord.TextChannel):
        raise ToolError("Threads cannot be started in this channel. Leave delivery as thread.")


#: Where the watch tools show: page watches run everywhere (`watches.require_watch_platform`).
WATCH_PLATFORMS = {"discord", "slack", "teams", "web"}

#: Plain words for what only an admin may approve.
ADMIN_ONLY = (
    "Only an admin can make a watch permanent or let it report more than "
    f"{watches.DEFAULT_WATCH_CAP} times a day. Ask an admin or an owner."
)


DEFAULT_LIFETIME_DAYS = 7


async def require_skip_defaults(
    runtime: McpRuntime,
    auth: AuthIdentity,
    origin: TurnOriginRow,
    *,
    source: str,
    delivery: WatchDelivery,
    lifetime_days: int,
    permanent: bool,
    server: str,
) -> None:
    """With the card skipped, a new watch can only be the default one.

    Nobody sees these choices, so the model may not widen them: it reports in
    this thread, ends after the default lifetime and reads Daimon's own tools.
    """
    if card_satisfied(auth) or not await watch_card_skipped(
        runtime.session_factory, auth.tenant_id, origin.responder_ma_agent_id, origin.platform
    ):
        return
    if source == "callback":
        raise ToolError(
            "Callback watches always need the approval card. Ask a server admin to set "
            "watch approval to Ask."
        )
    if (
        delivery != "thread"
        or permanent
        or lifetime_days != DEFAULT_LIFETIME_DAYS
        or server != DAIMON_SERVER_NAME
    ):
        raise ToolError(
            "Watches here are made without a card, so they report in this thread, last "
            f"{DEFAULT_LIFETIME_DAYS} days and read only Daimon's own tools. Leave the "
            "other settings out, or ask a server admin to set watch approval to Ask."
        )


async def admin_approval(
    runtime: McpRuntime,
    auth: AuthIdentity,
    *,
    permanent: bool,
    max_turns_per_day: int,
    check_ceiling: bool = True,
) -> uuid.UUID | None:
    """The fresh admin a permanent or above-default watch needs, or None when it needs none.

    The caller is the owner, so an admin owner approves their own; anyone else
    is refused. A daily limit above the operator's ceiling is refused for everyone.
    """
    if check_ceiling:
        async with runtime.session_factory() as db:
            ceilings = await watches.watch_ceilings(db, auth.tenant_id)
        if not 1 <= max_turns_per_day <= ceilings.per_watch:
            raise ToolError(
                f"A watch here can report 1 to {ceilings.per_watch} times a day. Ask for fewer."
            )
    if not permanent and max_turns_per_day <= watches.DEFAULT_WATCH_CAP:
        return None
    if not await fresh_admin(runtime, auth):
        raise ToolError(ADMIN_ONLY)
    return auth.account_id


async def create_watch_impl(
    runtime: McpRuntime,
    auth: AuthIdentity,
    *,
    origin_context_id: str,
    instructions: str,
    source: Literal["page_event", "poll", "callback"],
    server: str = DAIMON_SERVER_NAME,
    tool: str = "read_thread",
    arguments: dict[str, object] | None = None,
    projection: str = ".",
    rule: str = "change",
    interval: int = 300,
    lifetime_days: int = DEFAULT_LIFETIME_DAYS,
    key: str | None = None,
    evidence: list[str] | None = None,
    delivery: WatchDelivery = "thread",
    permanent: bool = False,
    max_turns_per_day: int | None = None,
    page: str | None = None,
    select: str | None = None,
    where: dict[str, JsonValue] | None = None,
) -> WatchSummary:
    origin = await require_attended_owner(
        runtime, auth, origin_context_id, tool_name="create_watch"
    )
    try:
        polled = "mcp_poll" if source == "poll" and server != DAIMON_SERVER_NAME else source
        watches.require_watch_platform(origin.platform, polled, tool)
    except ValueError as exc:
        raise ToolError(str(exc)) from exc
    if source == "page_event":
        if page is None:
            raise ToolError("Name the page to watch in `page`.")
        if delivery == "dm":
            raise ToolError("A page watch reports in this thread or a new one.")
    elif select is not None or where is not None:
        raise ToolError("`select` and `where` are for page watches; polls use `projection`.")
    if source == "page_event" or (polled == "poll" and tool == PAGE_DATA_TOOL):
        await _require_pages_here(runtime, auth.tenant_id, origin)
    principal_platform, owner_id = await owner_principal(runtime, auth, origin)
    await require_skip_defaults(
        runtime,
        auth,
        origin,
        source=source,
        delivery=delivery,
        lifetime_days=lifetime_days,
        permanent=permanent,
        server=server,
    )
    if source == "callback" and permanent:
        raise ToolError(
            "Whoever runs Daimon sets whether a callback watch is permanent; leave this out"
        )
    if source != "callback" and not permanent and not 1 <= lifetime_days <= 30:
        raise ToolError("Watch lifetime must be 1 to 30 days")
    # Left out, the default daily limit; the firing SQL still holds it to the ceiling.
    # A permanent page watch still ends with its page, so it needs no admin.
    approver = await admin_approval(
        runtime,
        auth,
        permanent=permanent and source != "page_event",
        max_turns_per_day=max_turns_per_day or watches.DEFAULT_WATCH_CAP,
        check_ceiling=max_turns_per_day is not None,
    )
    daily = max_turns_per_day or watches.DEFAULT_WATCH_CAP
    approved_by = approver if permanent else None
    now = datetime.now(UTC)
    expires_at = None if permanent else now + timedelta(days=lifetime_days)
    binding = ContinuationRequest(
        tenant_id=auth.tenant_id,
        platform=cast("ChatPlatform | Literal['web']", origin.platform),
        principal_platform=principal_platform,
        parent_channel_id=origin.parent_channel_id,
        thread_id=origin.thread_id,
        requester_account_id=auth.account_id,
        requester_external_user_id=owner_id,
        target_ma_agent_id=origin.responder_ma_agent_id,
        target_name=origin.responder_name,
        requested_work=None,
        reason="watch_fired",
        idempotency_key=uuid.uuid4(),
    )
    await require_delivery_allowed(runtime, auth, origin, delivery)
    if source == "page_event":
        assert page is not None
        try:
            row, key_id = await create_page_watch(
                runtime,
                auth,
                binding,
                slug=page,
                instructions=instructions,
                expires_at=expires_at,
                max_turns_per_day=daily,
                now=now,
                delivery=delivery,
                select_path=select,
                where=where,
            )
        except ValueError as exc:
            raise ToolError(str(exc)) from exc
        return summary(row, key_id=key_id)
    if source == "callback":
        return await create_callback_watch(
            runtime,
            auth,
            binding,
            instructions=instructions,
            lifetime=await callback_watch_terms(runtime.session_factory, runtime.settings, origin),
            now=now,
            delivery=delivery,
            max_turns_per_day=daily,
        )
    if server != DAIMON_SERVER_NAME:
        return await create_mcp_watch(
            runtime,
            auth,
            binding,
            server=server,
            instructions=instructions,
            tool=tool,
            arguments=arguments or {},
            projection=projection,
            rule=rule,
            interval=interval,
            expires_at=expires_at,
            now=now,
            key=key,
            evidence=evidence,
            delivery=delivery,
            max_turns_per_day=daily,
            permanent_approved_by=approved_by,
            origin=origin,
        )
    try:
        async with runtime.session_factory.begin() as db:
            watch = await watches.register_poll_watch(
                db,
                binding,
                instructions=instructions,
                tool=tool,
                arguments=arguments or {},
                projection=projection,
                rule=rule,
                interval=interval,
                expires_at=expires_at,
                now=now,
                key=key,
                evidence=evidence,
                delivery=delivery,
                max_turns_per_day=daily,
                permanent_approved_by=approved_by,
            )
            # Current owner/agent/seal policy, independently of the origin grant.
            await authorize_poll(runtime, watch)
        return summary(watch)
    except ValueError as exc:
        raise ToolError(str(exc)) from exc


async def _require_pages_here(
    runtime: McpRuntime, tenant_id: uuid.UUID, origin: TurnOriginRow
) -> None:
    """A page watch or page-data poll is made only where `artifacts` is On for this place and
    agent, as the page tools are (`CapabilityGateMiddleware`)."""
    place = FeaturePlace.of(
        tenant_id,
        origin.platform,
        origin.parent_channel_id,
        origin.thread_id,
        agent_id=origin.responder_ma_agent_id,
    )
    async with runtime.session_factory() as db:
        if not (await feature_in(db, runtime.settings, place, "artifacts")).on:
            raise ToolError('This source isn\'t available here. Use "poll" or "callback".')


async def callback_watch_terms(
    session_factory: async_sessionmaker[AsyncSession],
    settings: Settings | None,
    origin: TurnOriginRow,
) -> timedelta | None:
    """The rules every new callback link follows, from `create_watch` and from a relay
    wake link (`identity_relay`): never in a helper's turn, and only where the `watches`
    feature is on for this place and agent. Returns its `callback_watch_lifetime`; None
    is permanent."""
    refuse_helper(origin)
    place = FeaturePlace.of(
        origin.tenant_id,
        origin.platform,
        origin.parent_channel_id,
        origin.thread_id,
        agent_id=origin.responder_ma_agent_id,
    )
    async with session_factory() as db:
        if not (await feature_in(db, settings, place, "watches")).on:
            raise ToolError(f"Watches are turned off here. {ask_to_turn_on(FEATURES['watches'])}")
        return await watches.callback_lifetime(db, settings, origin.tenant_id)


async def create_callback_watch(
    runtime: McpRuntime,
    auth: AuthIdentity,
    binding: ContinuationRequest,
    *,
    instructions: str,
    lifetime: timedelta | None,
    now: datetime,
    delivery: WatchDelivery,
    max_turns_per_day: int,
) -> WatchSummary:
    """A watch fed by posts to a secret link, which goes only to the owner's DMs."""
    settings = load_watches_settings()
    base = settings.callback_base_url
    if base is None:
        raise ToolError("Callback watches are not set up on this Daimon")
    try:
        async with runtime.session_factory.begin() as db:
            watch, token = await watches.register_callback_watch(
                db,
                binding,
                instructions=instructions,
                lifetime=lifetime,
                now=now,
                delivery=delivery,
                max_turns_per_day=max_turns_per_day,
            )
    except ValueError as exc:
        raise ToolError(str(exc)) from exc
    try:
        await private_owner_message(
            runtime,
            auth,
            watch,
            content=(
                f"Callback link for watch {watch.id}:\n"
                f"{base}/callbacks/watches/{watch.id}/{token}\n"
                "Anyone with this link can wake the watch with a POST body of up to "
                f"{settings.callback_max_body_bytes // 1024} KiB. "
                "Keep it private. It is shown once and ends with the watch."
            ),
        )
    except BaseException:
        # A link nobody received is useless; do not leave the watch behind.
        async with runtime.session_factory.begin() as db:
            await watches.delete_watch(db, watch.id, now=datetime.now(UTC))
        raise
    return summary(watch)


async def require_owner_asked(
    runtime: McpRuntime, auth: AuthIdentity, origin: TurnOriginRow, *, now: datetime
) -> None:
    """The watch's yes is written only in a turn the owner began themselves."""
    held = None if auth.hold is None else auth.hold.channel_id
    shared = auth.requester_account_id is not None
    place = of_turn(
        origin,
        person=auth.requester_account_id or origin.account_id,
        asker_user_id=None if origin.platform == "web" else auth.platform_user_id,
        held=held,
    )
    async with runtime.session_factory() as db:
        mine = await standing.asked_by_owner(
            db, origin, place, owner=auth.account_id, shared=shared, now=now
        )
    if not mine:
        raise ValueError(standing.NOT_YOUR_OWN)


async def create_mcp_watch(
    runtime: McpRuntime,
    auth: AuthIdentity,
    binding: ContinuationRequest,
    *,
    server: str,
    instructions: str,
    tool: str,
    arguments: dict[str, object],
    projection: str,
    rule: str,
    interval: int,
    expires_at: datetime | None,
    now: datetime,
    key: str | None,
    evidence: list[str] | None,
    delivery: WatchDelivery = "thread",
    max_turns_per_day: int = watches.DEFAULT_WATCH_CAP,
    permanent_approved_by: uuid.UUID | None = None,
    origin: TurnOriginRow,
) -> WatchSummary:
    """A watch on a listed read tool of a server this agent attaches.

    `server` is the server's URL or its name on this agent; the canonical URL is
    what gets stored and checked, never the name. The tool's live listing is read
    with the poll's own credential before anything is saved. Where the server is a connection,
    making the watch in the owner's own turn is their yes to it for this watch alone.
    """
    watch_id, yes, kept = uuid.uuid4(), False, False
    try:
        agent = await retrieve_agent(
            runtime.client,
            binding.target_ma_agent_id,
            scope=resource_scope(tenant_id=str(auth.tenant_id)),
            records=runtime.session_factory,
        )
        reached = await reached_by(
            runtime.session_factory, tenant_id=auth.tenant_id, account_id=auth.account_id
        )
        held = usable_by(agent, reached)
        if server.lower().startswith("https://"):
            named = [item for item in held if same_ascii_mcp_url(item.address, server)]
        else:
            named = [
                item
                for item in held
                if item.name == server
                or (item.connection is not None and item.connection.name == server)
            ]
        if len(named) != 1 or named[0].name == DAIMON_SERVER_NAME:
            raise ValueError("This agent has no such server. Ask me to list its servers.")
        server_url = ascii_mcp_url(named[0].address)
        listed = require_listed(server_url, tool)
        args = TypeAdapter(dict[str, JsonValue]).validate_python(arguments)
        validate_mcp_poll(
            args,
            projection=projection,
            rule=rule,
            interval=interval,
            key=key,
            evidence=evidence or (),
        )
        source_server = attached_server(held, server_url, tool, name=named[0].name)
        server_name = source_server.name
        if await polling.needs_own_sign_in(
            runtime,
            held,
            source_server,
            auth.tenant_id,
            binding.target_ma_agent_id,
            auth.account_id,
        ):
            raise ValueError(
                "That server needs each person's own sign-in, which watches cannot use yet"
            )
        if operator_denied(runtime.settings.tool_safety, server_name=server_name, tool=tool):
            raise ValueError("Whoever runs this Daimon has blocked that tool")
        connection = source_server.connection
        if connection is not None:
            await require_owner_asked(runtime, auth, origin, now=now)
            if server not in (connection.name, source_server.name):
                raise ValueError(
                    f"Name this connection by its name, {connection.name}, so its owner sees "
                    "what they agree to."
                )
            async with runtime.session_factory.begin() as db:
                await standing.allow(
                    db,
                    tenant_id=auth.tenant_id,
                    account_id=auth.account_id,
                    agent_id=binding.target_ma_agent_id,
                    kind="watch",
                    place_id=str(watch_id),
                    connection_ids=[connection.id],
                )
            yes = True
        watching = polling.Watching(
            auth.tenant_id,
            binding.target_ma_agent_id,
            auth.account_id,
            binding.platform,
            binding.parent_channel_id,
            binding.thread_id,
            delivery,
            watch_id if yes else None,
        )
        try:
            # The same overall bound a poll has, so a slow server cannot hold the turn.
            async with (
                asyncio.timeout(25),
                polling.open_watched(
                    runtime,
                    watching,
                    source_server,
                    tool,
                    credential=listed.credential,
                    # No watch yet: the listing names nobody, as no tool is called.
                    relay=RelayBinding(str(agent.name)),
                ) as source,
            ):
                entry = await listed_read_tool(
                    runtime, source, server_name=server_name, tool=tool, arguments=args
                )
                digest = catalogue_digest(entry)
        except CredentialMissing:
            raise ToolError(
                "This tool reads with your own key, and no read-only key of yours is saved. "
                "Call request_watch_credential for this server so they can send it privately, "
                "then make the watch again. Never ask for the key in chat."
            ) from None
        except SourceRefused as exc:
            raise ValueError(str(exc)) from None
        except (McpCallError, TimeoutError, RecursionError):
            raise ValueError("Could not read that server's tool list. Try again later.") from None
        async with runtime.session_factory.begin() as db:
            watch = await watches.register_mcp_poll_watch(
                db,
                binding,
                instructions=instructions,
                server_url=server_url,
                server_name=server_name,
                tool=tool,
                arguments=dict(args),
                projection=projection,
                rule=rule,
                interval=interval,
                catalogue_digest=digest,
                expires_at=expires_at,
                now=now,
                key=key,
                evidence=evidence,
                delivery=delivery,
                max_turns_per_day=max_turns_per_day,
                permanent_approved_by=permanent_approved_by,
                watch_id=watch_id,
            )
            # Current owner/agent/seal policy, independently of the origin grant.
            await authorize_poll(runtime, watch)
        kept = True
        return summary(watch)
    except PollAccessRevoked:
        raise ToolError(
            "This agent cannot use that tool for a watch. Ask an admin or an owner."
        ) from None
    except ValueError as exc:
        raise ToolError(str(exc)) from exc
    finally:
        if yes and not kept:  # no watch was made: its yes goes too
            async with runtime.session_factory.begin() as db:
                await connection_consents.end_for_place(db, kind="watch", place_id=str(watch_id))


async def rotate_watch_impl(
    runtime: McpRuntime, auth: AuthIdentity, *, watch_id: str, origin_context_id: str | None = None
) -> WatchSummary:
    try:
        watch = await enrollment_preflight(
            runtime, auth, watch_id, origin_context_id, tool_name="rotate_watch_key"
        )
        if watch.source != "page_event":
            raise ValueError("Poll watches have no signing key")
        async with runtime.session_factory() as db:
            on_page = await artifact_pages.get(db, watch.page_id) is not None
        if on_page:
            return await rotate_page_key(runtime, auth, watch)
        key_id, key = secrets.token_hex(12), secrets.token_urlsafe(48)
        async with runtime.session_factory.begin() as db:
            current = await watches.require_owned_watch(
                db,
                uuid.UUID(watch_id),
                tenant_id=auth.tenant_id,
                account_id=auth.account_id,
                is_admin=False,
            )
            require_unchanged_enrollment(watch, current)
            await watches.rotate_signing_key(
                db,
                watch.id,
                key_id=key_id,
                key=key,
                expires_at=watch.expires_at or datetime.now(UTC) + watches.MAX_LIFETIME,
            )
        return await deliver_rotated_key(runtime, auth, watch, key_id=key_id, key=key)
    except ValueError as exc:
        raise ToolError(str(exc)) from exc


async def rotate_page_key(runtime: McpRuntime, auth: AuthIdentity, watch: WatchRow) -> WatchSummary:
    """A page watch's key is derived, not delivered: enroll a fresh one and say its id."""
    async with runtime.session_factory.begin() as db:
        current = await watches.require_owned_watch(
            db, watch.id, tenant_id=auth.tenant_id, account_id=auth.account_id, is_admin=False
        )
        require_unchanged_enrollment(watch, current)
        keys = tuple(k.get_secret_value() for k in runtime.settings.crypto.keys)
        key_id, _ = await watches.enroll_page_key(db, watch, keys, now=datetime.now(UTC))
    return summary(watch, key_id=key_id)


async def enrollment_preflight(
    runtime: McpRuntime,
    auth: AuthIdentity,
    watch_id: str,
    origin_context_id: str | None,
    *,
    tool_name: str,
) -> WatchRow:
    """Do provider I/O before acquiring the global firing/control lock."""
    async with runtime.session_factory() as db:
        row = await watches.get_watch(db, uuid.UUID(watch_id))
    if row is None or row.tenant_id != auth.tenant_id or row.owner_account_id != auth.account_id:
        raise ValueError("Watch not found")
    await require_attended_owner(runtime, auth, origin_context_id, tool_name=tool_name)
    await authorize_poll(runtime, row)
    return row


def require_unchanged_enrollment(before: WatchRow, current: WatchRow) -> None:
    # Poll bookkeeping may advance during I/O; binding, control state and
    # enrollment parameters must still be exactly those that were authorized.
    changing = {
        "baseline",
        "fire_count",
        "lease_owner",
        "lease_expires_at",
        "next_check_at",
        "backoff_until",
        "consecutive_errors",
    }
    if before.model_dump(exclude=changing) != current.model_dump(exclude=changing):
        raise ValueError("Watch changed during approval; retry enrollment")


async def deliver_rotated_key(
    runtime: McpRuntime, auth: AuthIdentity, watch: WatchRow, *, key_id: str, key: str
) -> WatchSummary:
    """Deliver an already-authorized key; failure pauses without exposing its value."""
    try:
        await private_key_delivery(runtime, auth, watch, key_id=key_id, key=key)
    except Exception:
        async with runtime.session_factory.begin() as db:
            await watches.pause_watch(db, watch.id, reason="key_delivery_failed")
        raise ToolError(
            "Private key delivery failed; watch paused. Rotate again to retry."
        ) from None
    return summary(watch, key_id=key_id)


async def manage_watch_impl(
    runtime: McpRuntime,
    auth: AuthIdentity,
    *,
    watch_id: str,
    action: Literal["show", "pause", "resume", "delete"],
    origin_context_id: str | None = None,
) -> WatchSummary:
    try:
        admin = await fresh_admin(runtime, auth)
        approved = None
        if action == "resume":
            approved = await enrollment_preflight(
                runtime, auth, watch_id, origin_context_id, tool_name="resume_watch"
            )
        async with runtime.session_factory.begin() as db:
            row = await watches.require_owned_watch(
                db,
                uuid.UUID(watch_id),
                tenant_id=auth.tenant_id,
                account_id=auth.account_id,
                is_admin=admin and action != "resume",
            )
            now = datetime.now(UTC)
            if action == "pause":
                await watches.pause_watch(db, row.id)
            elif action == "resume":
                assert approved is not None
                require_unchanged_enrollment(approved, row)
                await watches.resume_watch(db, row.id, now=now)
            elif action == "delete":
                await watches.delete_watch(db, row.id, now=now)
                return summary(row.model_copy(update={"status": "deleted"}))
            updated = await watches.get_watch(db, row.id)
            assert updated is not None
            return summary(updated)
    except ValueError as exc:
        raise ToolError(str(exc)) from exc


#: The fields an edit can change, in the order the card shows them. `lasts` is set
#: by `lifetime_days` or `permanent`.
EDITABLE = (
    "instructions",
    "arguments",
    "projection",
    "rule",
    "key",
    "evidence",
    "interval",
    "lasts",
    "max_turns_per_day",
    "delivery",
)


def lasts(expires_at: datetime | None) -> str:
    """How long a watch runs, as its edit card shows it."""
    return "permanent" if expires_at is None else f"until {expires_at:%Y-%m-%d %H:%M} UTC"


def editable(row: WatchRow) -> dict[str, JsonValue]:
    """A watch's current value for every field an edit can change."""
    return {
        "instructions": row.instructions,
        "arguments": cast(JsonValue, row.source_state.get("arguments") or {}),
        "projection": cast(JsonValue, row.rule.get("projection")),
        "rule": cast(JsonValue, row.rule.get("kind")),
        "key": cast(JsonValue, row.rule.get("key")),
        "evidence": cast(JsonValue, row.rule.get("evidence") or []),
        "interval": cast(JsonValue, row.source_state.get("interval")),
        "lasts": lasts(row.expires_at),
        "max_turns_per_day": row.max_turns_per_day,
        "delivery": row.delivery,
    }


class WatchEditRequest(BaseModel):
    """What an owner asked to change; None keeps a field."""

    instructions: str | None = None
    arguments: dict[str, JsonValue] | None = None
    projection: str | None = None
    rule: Literal["change", "added", "updated"] | None = None
    key: str | None = None
    evidence: list[str] | None = None
    interval: int | None = None
    lifetime_days: int | None = None
    permanent: bool | None = None
    max_turns_per_day: int | None = None
    delivery: WatchDelivery | None = None

    def after(self) -> dict[str, JsonValue]:
        """The new value of each field this edit changes, keyed like `editable`."""
        changed: dict[str, JsonValue] = {
            field: cast(JsonValue, value)
            for field, value in self.model_dump(
                exclude={"lifetime_days", "permanent"}, exclude_none=True
            ).items()
        }
        if self.permanent:
            changed["lasts"] = "permanent"
        elif self.lifetime_days is not None:
            changed["lasts"] = f"{self.lifetime_days} days from approval"
        return {field: changed[field] for field in EDITABLE if field in changed}

    def edit(self, now: datetime) -> watches.WatchEdit:
        if self.permanent and self.lifetime_days is not None:
            raise ValueError("A permanent watch has no lifetime. Leave lifetime_days out.")
        if self.permanent is False and self.lifetime_days is None:
            raise ValueError("Give lifetime_days for a watch that should end.")
        if self.lifetime_days is not None and not 1 <= self.lifetime_days <= 30:
            raise ValueError("Watch lifetime must be 1 to 30 days")
        lifetime: watches.Lifetime | None = (
            "permanent"
            if self.permanent
            else None
            if self.lifetime_days is None
            else now + timedelta(days=self.lifetime_days)
        )
        return watches.WatchEdit(
            instructions=self.instructions,
            arguments=None if self.arguments is None else dict(self.arguments),
            projection=self.projection,
            rule=self.rule,
            key=self.key,
            evidence=self.evidence,
            interval=self.interval,
            lifetime=lifetime,
            max_turns_per_day=self.max_turns_per_day,
            delivery=self.delivery,
        )


class WatchEditPreview(BaseModel):
    """An edit before approval: pass `revision` and `before` back to `update_watch` as given."""

    watch_id: uuid.UUID
    revision: int
    before: dict[str, JsonValue]
    after: dict[str, JsonValue]
    needs_admin: bool


async def _owned_for_edit(runtime: McpRuntime, auth: AuthIdentity, watch_id: str) -> WatchRow:
    """Only the owner edits: an admin may pause, delete and list another's watch, never edit."""
    async with runtime.session_factory() as db:
        row = await watches.get_watch(db, uuid.UUID(watch_id))
    if row is None or row.tenant_id != auth.tenant_id or row.owner_account_id != auth.account_id:
        raise ValueError("Watch not found")
    return row


def _needs_admin(row: WatchRow, request: WatchEditRequest) -> bool:
    permanent = (
        request.permanent
        if request.permanent is not None
        else row.expires_at is None and request.lifetime_days is None
    )
    daily = request.max_turns_per_day or row.max_turns_per_day
    return permanent or daily > watches.DEFAULT_WATCH_CAP


async def preview_watch_edit_impl(
    runtime: McpRuntime, auth: AuthIdentity, *, watch_id: str, request: WatchEditRequest
) -> WatchEditPreview:
    try:
        row = await _owned_for_edit(runtime, auth, watch_id)
        after = request.after()
        if not after:
            raise ValueError("Nothing to change. Say what should be different.")
        request.edit(datetime.now(UTC))
        current = editable(row)
        before = {field: current[field] for field in EDITABLE if field in after}
        before["delivery"] = current["delivery"]
        return WatchEditPreview(
            watch_id=row.id,
            revision=row.revision,
            before=before,
            after=after,
            needs_admin=_needs_admin(row, request),
        )
    except ValueError as exc:
        raise ToolError(str(exc)) from exc


async def check_edited_mcp_arguments(
    runtime: McpRuntime, row: WatchRow, arguments: dict[str, JsonValue]
) -> None:
    """New arguments for an MCP server poll must fit the tool the owner approved, as its
    server lists it now with the poll's own credential."""
    _, _, server, agent_name = await polling.authorize_source(runtime, row)
    assert server is not None, "a poll of an MCP server"
    tool = str(row.source_state.get("tool"))
    opening = polling.open_watched(
        runtime,
        polling.Watching.of(row),
        server,
        tool,
        credential=str(row.source_state.get("credential")),
        # Unbound, as at create: a listing names nobody and is no poll of this watch.
        relay=RelayBinding(agent_name),
    )
    try:
        async with asyncio.timeout(25), opening as source:
            entry = await listed_read_tool(
                runtime, source, server_name=server.name, tool=tool, arguments=arguments
            )
    except SourceRefused as exc:
        raise ValueError(str(exc)) from None
    except (McpCallError, TimeoutError, RecursionError):
        raise ValueError("Could not read that server's tool list. Try again later.") from None
    if catalogue_digest(entry) != row.source_state.get("catalogue_digest"):
        raise SourceChanged("The tool it checks changed on its server. Make a new watch.")


async def _apply_edit(
    db: AsyncSession,
    auth: AuthIdentity,
    row: WatchRow,
    expected_revision: int,
    edit: watches.WatchEdit,
    now: datetime,
    approver: uuid.UUID | None,
) -> WatchRow:
    locked = await watches.require_owned_watch(
        db, row.id, tenant_id=auth.tenant_id, account_id=auth.account_id
    )
    require_unchanged_enrollment(row, locked)
    return await watches.update_watch(
        db,
        row.id,
        tenant_id=auth.tenant_id,
        owner_account_id=auth.account_id,
        expected_revision=expected_revision,
        edit=edit,
        now=now,
        admin_account_id=approver,
    )


async def update_watch_impl(
    runtime: McpRuntime,
    auth: AuthIdentity,
    *,
    watch_id: str,
    origin_context_id: str | None,
    expected_revision: int,
    before: dict[str, JsonValue],
    request: WatchEditRequest,
) -> WatchSummary:
    """Change the owner's watch exactly as the card they approved showed it."""
    try:
        row = await _owned_for_edit(runtime, auth, watch_id)
        await require_attended_owner(runtime, auth, origin_context_id, tool_name="update_watch")
        after = request.after()
        if not after:
            raise ValueError("Nothing to change. Say what should be different.")
        current = editable(row)
        # The card showed `before`; it must be what is stored, or the card misled.
        if set(before) != set(after) | {"delivery"} or any(
            before[field] != current[field] for field in before
        ):
            raise ValueError("Watch changed during approval. Ask me to show the change again.")
        if row.revision != expected_revision:
            raise ValueError("Watch changed during approval. Ask me to show the change again.")
        now = datetime.now(UTC)
        edit = request.edit(now)
        approver: uuid.UUID | None = None
        if _needs_admin(row, request):
            approver = await admin_approval(
                runtime,
                auth,
                permanent=True,
                max_turns_per_day=request.max_turns_per_day or row.max_turns_per_day,
                check_ceiling=request.max_turns_per_day is not None,
            )
        elif request.max_turns_per_day is not None:
            await admin_approval(
                runtime, auth, permanent=False, max_turns_per_day=request.max_turns_per_day
            )
        if request.delivery is not None and request.delivery != row.delivery:
            await require_delivery_allowed(runtime, auth, row, request.delivery)
        if row.source == "mcp_poll" and request.arguments is not None:
            await check_edited_mcp_arguments(runtime, row, request.arguments)
        # Polling waits on the global watch lock, so build the edited watch, release the
        # lock for the provider checks, then save only if it would come out the same.
        async with runtime.session_factory() as db, db.begin() as dry_run:
            planned = await _apply_edit(db, auth, row, expected_revision, edit, now, approver)
            await dry_run.rollback()
        await authorize_poll(runtime, planned)
        async with runtime.session_factory.begin() as db:
            updated = await _apply_edit(db, auth, row, expected_revision, edit, now, approver)
            require_unchanged_enrollment(planned, updated)
        return summary(updated)
    except PollAccessRevoked:
        raise ToolError(
            "This agent cannot use that tool for a watch. Ask an admin or an owner."
        ) from None
    except ValueError as exc:
        raise ToolError(str(exc)) from exc


def register_watch_tools(mcp: FastMCP, runtime: McpRuntime) -> None:
    @mcp.tool(tags=WATCH_PLATFORMS)
    async def create_watch(  # pyright: ignore[reportUnusedFunction]
        ctx: Context,
        origin_context_id: str,
        instructions: str,
        source: Literal["poll", "callback", "page_event"],
        server: str = DAIMON_SERVER_NAME,
        tool: str = "read_thread",
        arguments: dict[str, object] | None = None,
        projection: str = ".",
        rule: Literal["change", "added", "updated"] = "change",
        interval: int = 300,
        lifetime_days: int = 7,
        key: str | None = None,
        evidence: list[str] | None = None,
        delivery: Literal["thread", "dm", "new_thread"] = "thread",
        permanent: bool = False,
        max_turns_per_day: int | None = None,
        page: str | None = None,
        select: str | None = None,
        where: dict[str, JsonValue] | None = None,
    ) -> WatchSummary:
        """Watch a listed read tool from this conversation, wake on posts to a secret link, or
        wake on a page's events.

        With source "callback" nothing is polled: Daimon DMs the owner a private link, and
        each POST to it (UTF-8 text, 4 KiB unless the deployment allows more) wakes the agent
        with that text as evidence. The link is never shown in chat or in this result and
        cannot be shown again; delete the watch and make a new one to change it. A callback
        watch needs a deployment that has set a callback address. It lasts as long as whoever runs
        Daimon allows (30 days unless they changed it, or permanent), so
        `lifetime_days` and `permanent` do not apply to it.
        The tool, server, arguments, projection, rule, interval and key fields are for polls.
        With source "page_event", `page` names a page you can use that sends events: each
        event its viewers send wakes the agent, and no key is shown or needed. `select` (such
        as `.data.vote`) keeps only that part of each event and skips events where it is
        empty. `where` wakes it only for events whose top-level fields match: each key
        maps to one allowed value or a list of up to 20, at most 8 keys, and every key must
        match, as in `{"event": ["vote", "undo"], "sender": "member"}`. The event's fields
        are `event`, `data`, `by`, `sender`, `page_visible_outside_workspace` and `at`.
        A page watch reports in this thread, or with "new_thread" in a new thread
        per report. `permanent=true` needs no admin for a page watch, which still ends
        with its page. A page holds up to 5 watches; someone who does not manage it holds
        one. Page watches work in every chat. Other sources are offered only where the
        deployment supports them, and a poll of artifact_db_query also works in the Daimon app.

        Binds the current human owner, tenant, agent and exact thread.
        `delivery` says where each report goes: "thread" (this thread, the default),
        "dm" (the owner's DM, never anyone else's) or "new_thread" (a new public thread
        under this thread's channel for each report). A watch made in a DM reports there,
        and one made in a private thread cannot use "new_thread". With "dm" each report
        stops, and the watch pauses, when Daimon may no longer DM its owner.
        Requires an attended turn origin and verified owner card approval.
        Backends without tool confirmation refuse enrollment.
        Polls run without an AI turn; firings
        use unattended read-and-report turns and current access/spend checks.
        Only tools on this deployment's watch list (set by whoever runs Daimon) can be
        checked; by default that is read_thread, read_channel and artifact_db_query (a
        page's data, read as the owner) on daimon-mcp. An
        unlisted tool is refused, and a watch whose tool is taken off the list pauses
        and its owner is told. For read_thread and read_channel the arguments must name
        a source different from the reporting thread.
        `server` is "daimon-mcp" (the default) or, for a tool on another MCP server this
        agent attaches, that server's https URL; pass the URL so the approval card shows
        its host. A server name on this agent is also accepted and resolved to its URL,
        which is what is stored. Such a tool must be listed for that URL, enabled on
        this agent, and its server must say it only reads (readOnlyHint true, not
        destructive); that hint can only refuse, never allow. Its listing is read when
        the watch is made and on every poll, and a change pauses the watch. Servers
        that need each person's own browser sign-in are refused. A tool listed to read
        with the owner's own key needs that key first: if none is saved, call
        request_watch_credential so they send it privately, never in chat.
        Projection supports `.`, `.field.nested`, `.rows[0].field` and one `[]` step
        such as `.rows[].content`; other jq expressions are refused. Polls start with a
        saved baseline and compare change, added array elements, or updated object keys,
        no more often than the tool's listed shortest interval (at most every 86400 s).
        With rule `added`, `key` (such as `.rows[].id`) compares items by that field and
        keeps only short fingerprints of the keys, and `evidence` lists up to 8 fields
        (such as `.content`) to report for each new item. One report holds at most 20
        items and counts the rest as omitted.
        Lifetime is 1–30 days. `permanent=true` has no end date and needs the owner
        to be a freshly checked admin; a permanent watch paused for 30 days expires,
        and an owner has at most 5. `max_turns_per_day` (default 24) is how many
        reports a day this watch may make, up to the ceiling whoever runs Daimon sets;
        above 24 also needs an admin. Producers remain disabled until both operator
        gates are enabled.
        """
        return await create_watch_impl(
            runtime,
            await _auth(ctx),
            origin_context_id=origin_context_id,
            instructions=instructions,
            source=source,
            server=server,
            tool=tool,
            arguments=arguments,
            projection=projection,
            rule=rule,
            interval=interval,
            lifetime_days=lifetime_days,
            key=key,
            evidence=evidence,
            delivery=delivery,
            permanent=permanent,
            max_turns_per_day=max_turns_per_day,
            page=page,
            select=select,
            where=where,
        )

    @mcp.tool(tags={"discord"})
    async def preview_watch_edit(  # pyright: ignore[reportUnusedFunction]
        ctx: Context,
        watch_id: str,
        instructions: str | None = None,
        arguments: dict[str, JsonValue] | None = None,
        projection: str | None = None,
        rule: Literal["change", "added", "updated"] | None = None,
        key: str | None = None,
        evidence: list[str] | None = None,
        interval: int | None = None,
        lifetime_days: int | None = None,
        permanent: bool | None = None,
        max_turns_per_day: int | None = None,
        delivery: Literal["thread", "dm", "new_thread"] | None = None,
    ) -> WatchEditPreview:
        """Show what an edit to your watch would change, old and new, without changing it.

        Call this first, then `update_watch` with the same changes, `expected_revision`
        set to `revision` and `before` exactly as returned. Only the owner can edit; an
        admin can pause, delete and list another owner's watch but not edit it. Leave
        a field out to keep it. `key=""` and `evidence=[]` remove them. The tool and its
        server never change: make a new watch for another source. `lifetime_days`
        (1–30) counts from approval; `permanent=true` and `max_turns_per_day` above 24
        need the owner to be an admin (`needs_admin`).
        """
        return await preview_watch_edit_impl(
            runtime,
            await _auth(ctx),
            watch_id=watch_id,
            request=WatchEditRequest(
                instructions=instructions,
                arguments=arguments,
                projection=projection,
                rule=rule,
                key=key,
                evidence=evidence,
                interval=interval,
                lifetime_days=lifetime_days,
                permanent=permanent,
                max_turns_per_day=max_turns_per_day,
                delivery=delivery,
            ),
        )

    @mcp.tool(tags={"discord"})
    async def update_watch(  # pyright: ignore[reportUnusedFunction]
        ctx: Context,
        watch_id: str,
        origin_context_id: str,
        expected_revision: int,
        before: dict[str, JsonValue],
        instructions: str | None = None,
        arguments: dict[str, JsonValue] | None = None,
        projection: str | None = None,
        rule: Literal["change", "added", "updated"] | None = None,
        key: str | None = None,
        evidence: list[str] | None = None,
        interval: int | None = None,
        lifetime_days: int | None = None,
        permanent: bool | None = None,
        max_turns_per_day: int | None = None,
        delivery: Literal["thread", "dm", "new_thread"] | None = None,
    ) -> WatchSummary:
        """Change your watch in place, after `preview_watch_edit`, with the same changes.

        `expected_revision` and `before` come from that preview, unchanged; the owner's
        card shows each change as old → new and where the watch reports. Requires an
        attended owner turn and verified owner card approval; backends without tool
        confirmation refuse. Refused when the watch changed since the preview. Queued
        reports from before the edit are dropped, and the next check saves a new
        starting point without reporting, so only later changes report.
        """
        return await update_watch_impl(
            runtime,
            await _auth(ctx),
            watch_id=watch_id,
            origin_context_id=origin_context_id,
            expected_revision=expected_revision,
            before=before,
            request=WatchEditRequest(
                instructions=instructions,
                arguments=arguments,
                projection=projection,
                rule=rule,
                key=key,
                evidence=evidence,
                interval=interval,
                lifetime_days=lifetime_days,
                permanent=permanent,
                max_turns_per_day=max_turns_per_day,
                delivery=delivery,
            ),
        )

    @mcp.tool(tags=WATCH_PLATFORMS)
    async def list_watches(  # pyright: ignore[reportUnusedFunction]
        ctx: Context, scope: Literal["mine", "all"] = "mine"
    ) -> list[WatchListEntry]:
        """List your watches in this workspace; admins may list every owner's with scope "all".

        Includes paused imports and expiry. `scope="all"` stays within this workspace and
        rechecks admin live, like admin show, pause and delete; anyone else is refused. Each entry
        names its owner, status and pause reason, source and destination kind, expiry, fires
        in the past day, last firing and consecutive errors. Never instructions, signing
        secrets or source evidence.
        """
        return await list_watches_impl(runtime, await _auth(ctx), scope=scope)

    @mcp.tool(tags=WATCH_PLATFORMS)
    async def show_watch(ctx: Context, watch_id: str) -> WatchSummary:  # pyright: ignore[reportUnusedFunction]
        """Show your watch's immutable destination, source, status and expiry. Admins may inspect
        within their workspace.
        """
        return await manage_watch_impl(runtime, await _auth(ctx), watch_id=watch_id, action="show")

    @mcp.tool(tags=WATCH_PLATFORMS)
    async def pause_watch(ctx: Context, watch_id: str) -> WatchSummary:  # pyright: ignore[reportUnusedFunction]
        """Pause your watch and cancel its queued wakes. Admins may pause another
        owner's watch.
        """
        return await manage_watch_impl(runtime, await _auth(ctx), watch_id=watch_id, action="pause")

    @mcp.tool(tags=WATCH_PLATFORMS)
    async def resume_watch(ctx: Context, watch_id: str, origin_context_id: str) -> WatchSummary:  # pyright: ignore[reportUnusedFunction]
        """Resume your paused watch from an attended owner turn after fresh access checks.
        Only the owner may resume; an admin cannot override the owner pause.
        Server-side owner card proof is required, including with tool safety off.
        Backends without tool confirmation refuse.
        Imported watches require operator confirmation; source_unmapped never resumes.
        """
        return await manage_watch_impl(
            runtime,
            await _auth(ctx),
            watch_id=watch_id,
            action="resume",
            origin_context_id=origin_context_id,
        )

    @mcp.tool(tags={"discord"})
    async def rotate_watch_key(ctx: Context, watch_id: str, origin_context_id: str) -> WatchSummary:  # pyright: ignore[reportUnusedFunction]
        """Rotate a watch's signing key, revoke the old key and cancel queued wakes. A page
        watch's new key is set up by Daimon; any other's goes to its owner by private DM once.
        Requires an attended owner turn; an admin cannot rotate another owner's key.
        Server-side owner card proof is required; backends without tool confirmation refuse.
        """
        return await rotate_watch_impl(
            runtime, await _auth(ctx), watch_id=watch_id, origin_context_id=origin_context_id
        )

    @mcp.tool(tags=WATCH_PLATFORMS)
    async def delete_watch(ctx: Context, watch_id: str) -> WatchSummary:  # pyright: ignore[reportUnusedFunction]
        """Delete your watch and its retained evidence after cancelling queued wakes; admins may
        delete within their workspace.
        """
        return await manage_watch_impl(
            runtime, await _auth(ctx), watch_id=watch_id, action="delete"
        )
