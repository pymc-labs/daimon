"""Legacy routines tools (prefer workflows): create / list / get / update / delete, and an
admin's sandbox opt-in.

``register_routines_tools(mcp, runtime)`` wires the ``@mcp.tool`` closures for
this group; each closure delegates to a module-private ``_*_impl`` function
that can be unit-tested without a FastMCP Context.

Partition scope: all five tools operate within the tenant from the caller's
JWT claims, and a non-admin sees and changes only the routines they created.
Cross-partition or someone else's access raises ``ToolError("routine not
found")`` — same message for unknown vs. forbidden IDs so existence is not
leaked.
"""

from __future__ import annotations

from collections.abc import Awaitable, Callable, Iterator
from contextlib import contextmanager
from dataclasses import replace
from typing import Annotated, cast
from uuid import UUID

import discord
import httpx
from daimon.adapters.mcp.auth.resolver import AuthIdentity
from daimon.adapters.mcp.confirmed_call import attended_owner_call
from daimon.adapters.mcp.runtime import McpRuntime
from daimon.adapters.mcp.tools._authz_facts import mcp_subject
from daimon.adapters.mcp.tools._call_place import web_origin
from daimon.adapters.mcp.tools._channel_policy import (
    get_session_turn_origin,
    get_verified_origin,
    require_schedulable,
    turn_origin_place,
)
from daimon.adapters.mcp.tools._ctx import _auth  # pyright: ignore[reportPrivateUsage]
from daimon.adapters.mcp.tools._private_argument import private_boolean, private_switch
from daimon.adapters.mcp.tools._private_job_words import by_provider
from daimon.adapters.mcp.tools._rule_view import load_isolation_view
from daimon.adapters.mcp.tools._web_url import WebUrl, tenant_links
from daimon.adapters.mcp.tools._words import admin_noun
from daimon.adapters.mcp.tools.channel_budgets import origin_budget_channel
from daimon.adapters.mcp.tools.discord._client import (
    _require_bot_token,  # pyright: ignore[reportPrivateUsage]
    _require_discord_identity,  # pyright: ignore[reportPrivateUsage]
    _require_guild_id,  # pyright: ignore[reportPrivateUsage]
    _resolve_member,  # pyright: ignore[reportPrivateUsage]
    rest_client,
)
from daimon.adapters.mcp.tools.discord._visibility import (
    _ensure_thread_parent_cached,  # pyright: ignore[reportPrivateUsage]
    _is_thread_member,  # pyright: ignore[reportPrivateUsage]
)
from daimon.adapters.mcp.tools.setup_target import origin_channel_id
from daimon.adapters.mcp.tools.slack._client import (
    _require_slack_identity,  # pyright: ignore[reportPrivateUsage]
    _require_team_id,  # pyright: ignore[reportPrivateUsage]
    slack_web_client,
)
from daimon.adapters.mcp.tools.slack._visibility import (
    _is_guest,  # pyright: ignore[reportPrivateUsage]
    _is_user_in_channel,  # pyright: ignore[reportPrivateUsage]
)
from daimon.adapters.mcp.tools.teams._directory import (
    graph_for,
    locate_channel,
    require_client,
    split_thread,
)
from daimon.core import routine_service
from daimon.core.access_policy import TenantAccessPolicy
from daimon.core.admin_actions import DelegatedAction
from daimon.core.authz import Action, Subject, authorize, build_subject
from daimon.core.channel_backend import agent_native_provider
from daimon.core.channel_changes import ChannelChangeRefused
from daimon.core.discord_membership import verify_discord_source
from daimon.core.errors import RoutineMoved, StoreError
from daimon.core.features.service import FeatureActor
from daimon.core.features.snapshot import FeaturePlace, place_guardrail
from daimon.core.membership_subject import resolve_subject
from daimon.core.permissions import dm_source_limited
from daimon.core.private_job import PRIVATE_JOB_CONFIRMATION
from daimon.core.private_job_words import (
    PRIVATE_JOB_HOSTED_CONFIRMATION,
    PRIVATE_JOB_WEB_REFUSAL,
)
from daimon.core.provider_switch_rules import private_jobs_hosted
from daimon.core.routine_delivery import discord_creator_may_post
from daimon.core.routine_destinations import slack_may_deliver
from daimon.core.routine_sandbox import (
    change_sandbox,
    current_pin,
    opted_in_by_many,
    routine_place,
)
from daimon.core.routine_service import (
    CallView,
    ChannelAgentName,
    DestinationResolver,
    NewRoutine,
    Placement,
    RoutineCaller,
    RoutineChange,
    RoutineEnv,
    RoutineRefused,
    RoutineSource,
    SourceResolver,
)
from daimon.core.routines import routine_for_reader
from daimon.core.scope import ScopeContext
from daimon.core.security_audit import record_authz_denial, record_policy_decision
from daimon.core.slack_destination import SLACK_PLACE_GONE
from daimon.core.stores import routines as routines_store
from daimon.core.stores.access_policy import AccessPolicyUnreadable, load_access_policy
from daimon.core.stores.direct_messages import DM_SCOPE_PREFIX, get_conversation_by_scope
from daimon.core.stores.domain import (
    CatchUpPolicy,
    RoutineDestinationKind,
    RoutineRow,
    TurnOriginRow,
)
from daimon.core.stores.scoped_config_read import resolve
from daimon.core.teams_graph import GraphUnavailable
from fastmcp import Context, FastMCP
from fastmcp.exceptions import ToolError
from fastmcp.tools.base import Tool
from pydantic import BaseModel, BeforeValidator
from slack_sdk.errors import SlackApiError
from sqlalchemy.ext.asyncio import AsyncSession


class DeleteResult(BaseModel):
    deleted: bool
    routine_id: str


class PlaceUnchecked(ToolError):
    """The platform could not be asked about a place just now: a routine save refuses it as
    any other `ToolError`; a workflow publish only warns."""


async def _resolve_discord_destination(
    runtime: McpRuntime, auth: AuthIdentity, *, kind: str | None, destination_id: str
) -> tuple[str | None, str | None]:
    """(parent_channel_id, category_id) of a channel or thread in the caller's
    guild that the CALLER may post in; `kind` None takes either.

    A routine posts on its creator's behalf, so the caller must be able to post
    there: `discord_creator_may_post`, the rule delivery applies again when the
    routine fires. The member is resolved with roles hydrated, and a thread's
    permissions come from its cached parent, as delivery reads them.
    """
    guild_id = _require_guild_id(auth)
    caller = _require_discord_identity(auth)
    try:
        async with rest_client(_require_bot_token(runtime)) as client:
            _, member = await _resolve_member(client, guild_id, caller)
            channel = await client.fetch_channel(int(destination_id))
            if isinstance(channel, discord.Thread):
                if kind == "channel":
                    raise ToolError(f"{destination_id} is a thread: use destination_kind=thread")
                parent = await _ensure_thread_parent_cached(channel)
                category = getattr(parent, "category_id", None)
                placement = (str(channel.parent_id), str(category) if category else None)
            elif isinstance(channel, discord.TextChannel):
                if kind == "thread":
                    raise ToolError(f"{destination_id} is a channel: use destination_kind=channel")
                category = channel.category_id
                placement = (None, str(category) if category else None)
            else:
                raise ToolError(f"{destination_id} is not a text channel or thread")
            if str(channel.guild.id) != guild_id:
                raise ToolError(f"{destination_id} is not in this server")
            if not await _discord_caller_may_post(channel, member, caller):
                raise ToolError(
                    f"You can't post in {destination_id}, so a routine can't deliver there "
                    "for you. Nothing was saved.\n"
                    "Pick a channel you can post in, or ask an admin or an owner for access."
                )
            return placement
    except (discord.NotFound, discord.Forbidden) as err:
        raise ToolError(
            f"daimon cannot see {destination_id} in this server; check the id and that "
            "daimon has access to it"
        ) from err


async def _discord_caller_may_post(
    channel: discord.TextChannel | discord.Thread, member: discord.Member, caller: str
) -> bool:
    """The facts `discord_creator_may_post` needs, read as delivery reads them."""
    administrator = member.guild_permissions.administrator
    is_thread = isinstance(channel, discord.Thread)
    is_private_thread = False
    is_thread_member = False
    if isinstance(channel, discord.Thread):
        perms = (await _ensure_thread_parent_cached(channel)).permissions_for(member)
        is_private_thread = channel.type is discord.ChannelType.private_thread
        if is_private_thread and not (administrator or perms.manage_threads):
            is_thread_member = await _is_thread_member(channel, int(caller))
    else:
        perms = channel.permissions_for(member)
    return discord_creator_may_post(
        administrator=administrator,
        view_channel=perms.view_channel,
        send_messages=perms.send_messages,
        is_thread=is_thread,
        send_messages_in_threads=perms.send_messages_in_threads,
        is_private_thread=is_private_thread,
        manage_threads=perms.manage_threads,
        is_thread_member=is_thread_member,
    )


async def _resolve_slack_destination(
    runtime: McpRuntime, auth: AuthIdentity, *, kind: str | None, destination_id: str
) -> tuple[str | None, str | None]:
    """Check the channel (and thread) exists in the caller's workspace and may be delivered to.

    `slack_may_deliver` decides, as for the web app: daimon in a channel that is
    not archived, and the caller with the access the channel tools require.
    """
    channel_id, _, thread_ts = destination_id.partition(":")
    client = await slack_web_client(runtime, team_id=_require_team_id(auth))
    try:
        info = await client.conversations_info(channel=channel_id)  # pyright: ignore[reportUnknownMemberType]
        channel = cast("dict[str, object]", info["channel"])
        is_archived = bool(channel.get("is_archived"))
        bot_is_member = bool(channel.get("is_member"))
        is_im_or_mpim = bool(channel.get("is_im") or channel.get("is_mpim"))
        is_private = bool(channel.get("is_private"))
        is_guest = False
        caller_is_member = False
        if bot_is_member and not is_archived and not is_im_or_mpim:
            caller = _require_slack_identity(auth)
            is_guest = await _is_guest(client, user_id=caller)
            if is_private or is_guest:
                caller_is_member = await _is_user_in_channel(
                    client, channel_id=channel_id, user_id=caller
                )
        if not slack_may_deliver(
            bot_is_member=bot_is_member,
            is_archived=is_archived,
            is_im_or_mpim=is_im_or_mpim,
            is_private=is_private,
            is_guest=is_guest,
            caller_is_member=caller_is_member,
        ):
            if is_archived:
                raise ToolError(
                    f"{channel_id} is archived, so a routine can't deliver there. "
                    "Nothing was saved.\n"
                    "Pick another channel, or ask an admin or an owner to unarchive it."
                )
            if not bot_is_member:
                raise ToolError(
                    f"Daimon isn't in {channel_id}, so a routine can't deliver there. "
                    "Nothing was saved.\n"
                    "Invite it to the channel first, or ask an admin or an owner to."
                )
            raise ToolError(
                f"You can't post in {channel_id}, so a routine can't deliver there for you. "
                "Nothing was saved.\n"
                "Pick a channel you can post in, or ask an admin or an owner for access."
            )
        if kind == "thread":
            replies = await client.conversations_replies(  # pyright: ignore[reportUnknownMemberType]
                channel=channel_id, ts=thread_ts, limit=1
            )
            if not cast("list[object]", replies.get("messages") or []):  # pyright: ignore[reportUnknownMemberType]
                raise ToolError(f"no thread {thread_ts} in {channel_id}")
    except SlackApiError as err:
        error = cast("dict[str, object]", err.response.data).get("error")  # pyright: ignore[reportUnknownMemberType]
        if error not in SLACK_PLACE_GONE:
            raise PlaceUnchecked(
                f"Slack couldn't check {destination_id} just now ({error}). Nothing was saved."
            ) from err
        raise ToolError(
            f"Slack could not find {destination_id} here "
            f"({cast('dict[str, object]', err.response.data).get('error')}). Nothing was saved."  # pyright: ignore[reportUnknownMemberType]
        ) from err
    return None, None


async def _resolve_teams_destination(
    runtime: McpRuntime, auth: AuthIdentity, *, destination_id: str
) -> str:
    """The destination's channel, in a team daimon is in, with the caller on its roster.

    A thread's root must exist; when Graph cannot be read, delivery decides.
    """
    client, caller = require_client(runtime, auth)
    channel_id, root = split_thread(destination_id)
    ref = await locate_channel(runtime, auth, client, channel_id)
    try:
        is_member = await client.is_member(ref.channel_id, caller)
    except (httpx.HTTPError, ValueError) as err:
        raise PlaceUnchecked(
            f"could not confirm you are in {ref.channel_name}. Nothing was saved."
        ) from err
    if not is_member:
        raise ToolError(
            f"you are not in {ref.channel_name}, so a routine cannot deliver there for you. "
            "Nothing was saved."
        )
    if root is not None:
        try:
            await graph_for(client).get_message(ref.group_id, ref.channel_id, root)
        except GraphUnavailable as err:
            if err.status == 404:
                raise ToolError(
                    f"no thread {root} in {ref.channel_name}. Nothing was saved."
                ) from err
    return ref.channel_id


def _saving_caller(runtime: McpRuntime, auth: AuthIdentity) -> RoutineCaller:
    """The caller for a save: a Discord person's roles are read fresh, never cached.

    A role-gated agent's routine is saved only by someone who holds its roles
    right now; nothing else (an agent key, another platform) can show that.
    """
    caller = _caller(auth)
    if (
        auth.platform != "discord"
        or auth.platform_user_id is None
        or auth.is_external_agent
        or auth.client
    ):
        return caller
    user_id = auth.platform_user_id

    async def fresh() -> Subject:
        live = await resolve_subject(
            runtime.session_factory,
            runtime.membership_resolver,
            tenant_id=auth.tenant_id,
            user_id=user_id,
            require_fresh=True,
        )
        return replace(
            caller.subject,
            role_ids=live.role_ids,
            verified_membership=live.verified_membership,
            membership_fresh=live.membership_fresh,
        )

    return replace(caller, fresh_subject=fresh)


async def _private_caller(runtime: McpRuntime, auth: AuthIdentity) -> RoutineCaller:
    caller = _saving_caller(runtime, auth)
    origin = await get_session_turn_origin(runtime, auth)
    web = await web_origin(runtime, auth)
    if web is not None and web.human_invocation:
        raise ToolError(PRIVATE_JOB_WEB_REFUSAL)
    return replace(caller, attended_owner=attended_owner_call(auth, origin))


def _caller(auth: AuthIdentity) -> RoutineCaller:
    return RoutineCaller(
        tenant_id=auth.tenant_id,
        subject=mcp_subject(auth),
        platform=auth.platform or "",
        is_admin=auth.admin_for(DelegatedAction.ROUTINES),
        hold=auth.hold,
        own_agent_ids=frozenset(i for i in (auth.agent_id or auth.chat_agent_id,) if i is not None),
        admin_noun=admin_noun(auth.platform),
    )


def _destination_resolver(runtime: McpRuntime, auth: AuthIdentity) -> DestinationResolver:
    """Looks a destination up on the caller's platform as the caller (see the resolvers above)."""

    async def resolve(kind: RoutineDestinationKind, destination_id: str) -> Placement:
        return await resolve_place(runtime, auth, kind, destination_id)

    return resolve


async def resolve_place(
    runtime: McpRuntime,
    auth: AuthIdentity,
    kind: RoutineDestinationKind | None,
    destination_id: str,
) -> Placement:
    """A destination on the caller's platform, checked as the caller; `kind` None takes a
    Discord channel or thread, whichever the id is."""
    if auth.platform == "discord":
        parent_id, category_id = await _resolve_discord_destination(
            runtime, auth, kind=kind, destination_id=destination_id
        )
        return Placement(
            channel_id=destination_id, parent_channel_id=parent_id, category_id=category_id
        )
    if auth.platform == "teams":
        # Teams has no categories; a thread is checked as itself under its channel.
        channel_id = await _resolve_teams_destination(runtime, auth, destination_id=destination_id)
        return Placement(
            channel_id=destination_id,
            parent_channel_id=None if kind == "channel" else channel_id,
        )
    parent_id, category_id = await _resolve_slack_destination(
        runtime, auth, kind=kind, destination_id=destination_id
    )
    return Placement(
        channel_id=destination_id.partition(":")[0],
        parent_channel_id=parent_id,
        category_id=category_id,
    )


def _channel_agent_name(runtime: McpRuntime, auth: AuthIdentity) -> ChannelAgentName:
    async def name(channel_id: str) -> str | None:
        async with runtime.session_factory() as session:
            config = await resolve(
                session,
                context=ScopeContext(tenant_id=auth.tenant_id, channel_id=channel_id),
                default=runtime.deployment_default,
            )
        return config.agent_name

    return name


_UNSOURCED = "The private conversation's source could not be established."


def _source_resolver(
    runtime: McpRuntime,
    auth: AuthIdentity,
    origin_context_id: str | None,
    verified: Callable[[], Awaitable[TurnOriginRow | None]],
) -> SourceResolver:
    """Where a chat-made routine comes from: the channel and thread of the turn it names.

    A routine made in a private conversation comes from the channel that conversation
    was moved from. On Discord, a DM routine's source, and any source not read from a
    verified turn, is checked against the server.
    """

    async def resolve(
        kind: RoutineDestinationKind | None, destination_id: str | None, budget: str | None
    ) -> RoutineSource:
        origin = await verified()
        if origin_context_id is not None and origin is None:
            raise ToolError("The routine's source origin could not be verified.")
        channel_id = budget
        thread_id = destination_id if kind == "thread" else None
        source_id: str | None = None
        private = (
            auth.platform == "discord"
            and origin is not None
            and origin.thread_id.startswith(DM_SCOPE_PREFIX)
        )
        if private and origin is not None:
            user_id = auth.platform_user_id
            async with runtime.session_factory() as session:
                conversation = await get_conversation_by_scope(
                    session,
                    tenant_id=auth.tenant_id,
                    account_id=auth.account_id,
                    scope_id=origin.thread_id,
                )
                policy = await _policy(session, auth)
            if (
                conversation is None
                or conversation.external_user_id != user_id
                or conversation.platform != "discord"
                or conversation.workspace_id != _require_guild_id(auth)
            ):
                raise ToolError(_UNSOURCED)
            if conversation.source_channel_id is None:
                if (
                    not conversation.is_cold
                    or conversation.source_thread_id is not None
                    or conversation.source_thread_keys
                ):
                    raise ToolError(_UNSOURCED)
                channel_id, thread_id = None, None
            else:
                source_id = conversation.source_thread_id or conversation.source_channel_id
                channel_id = conversation.source_channel_id
                thread_id = conversation.source_thread_id
                if kind == "dm" and dm_source_limited(
                    policy,
                    source_channel_id=channel_id,
                    source_thread_id=thread_id,
                    source_thread_keys=conversation.source_thread_keys or (),
                ):
                    raise ToolError("A routine from a restricted source cannot deliver by DM.")
        elif origin is not None and not origin.thread_id.startswith(DM_SCOPE_PREFIX):
            channel_id = origin.parent_channel_id
            thread_id = origin.thread_id if origin.thread_id != origin.parent_channel_id else None
            source_id = thread_id or channel_id
        elif kind in (None, "dm"):
            source_id = channel_id
        if source_id is not None and (
            kind == "dm" or private or (origin is None and auth.platform == "discord")
        ):
            try:
                verified_channel, thread_id = await verify_discord_source(
                    _require_bot_token(runtime),
                    guild_id=_require_guild_id(auth),
                    channel_id=source_id,
                )
            except StoreError as exc:
                raise ToolError(str(exc)) from exc
            if private and verified_channel != channel_id:
                raise ToolError("The private conversation's source parent could not be verified.")
            channel_id = verified_channel
        return RoutineSource(channel_id=channel_id, thread_id=thread_id)

    return resolve


async def _policy(session: AsyncSession, auth: AuthIdentity) -> TenantAccessPolicy:
    try:
        return await load_access_policy(session, tenant_id=auth.tenant_id)
    except AccessPolicyUnreadable as err:
        raise ToolError("the access settings here could not be read; nothing was saved") from err


def _env(
    runtime: McpRuntime,
    auth: AuthIdentity,
    *,
    origin_context_id: str | None = None,
    verified_origin: bool = False,
    saving: bool = False,
) -> RoutineEnv:
    """The service's view of this call. `verified_origin` reads the turn the call names.

    `saving` is a create or an update: its view is refused to a turn that read a limited
    room through own-DM reach (`require_schedulable`), after the input checks that need
    no read.
    """
    origins: list[TurnOriginRow | None] = []

    async def verified() -> TurnOriginRow | None:
        if not origins:
            origins.append(await get_verified_origin(runtime, auth, origin_context_id))
        return origins[0]

    async def load_view() -> CallView:
        if saving:
            await require_schedulable(runtime, auth)
        origin = await verified() if verified_origin else None
        viewer = await load_isolation_view(
            runtime,
            auth,
            location_channel_id=origin_channel_id(origin) if verified_origin else None,
        )
        return CallView(
            viewer=viewer, origin=turn_origin_place(origin) if origin is not None else None
        )

    async def origin_budget() -> str | None:
        return await origin_budget_channel(runtime.session_factory, auth, origin_context_id)

    async def require_destination() -> bool:
        place = FeaturePlace.of(auth.tenant_id, auth.platform or "web", None)
        found = await place_guardrail(
            runtime.session_factory, runtime.settings, place, "require_routine_destination"
        )
        return found.on

    return RoutineEnv(
        sessionmaker=runtime.session_factory,
        anthropic=runtime.client,
        resolve_destination=_destination_resolver(runtime, auth),
        channel_agent_name=_channel_agent_name(runtime, auth),
        load_view=load_view,
        origin_budget_channel=origin_budget,
        resolve_source=_source_resolver(runtime, auth, origin_context_id, verified)
        if verified_origin
        else None,
        require_destination=require_destination,
    )


@contextmanager
def _tool_errors() -> Iterator[None]:
    """The service's plain-text refusals, as the tool error the caller reads."""
    try:
        yield
    except RoutineRefused as err:
        raise ToolError(str(err)) from err


async def _create_routine_impl(
    runtime: McpRuntime,
    auth: AuthIdentity,
    *,
    agent_name: str,
    cron_expr: str,
    timezone: str,
    trigger_message: str,
    enabled: bool = True,
    catch_up_policy: CatchUpPolicy = "skip",
    destination_kind: RoutineDestinationKind | None = None,
    destination_id: str | None = None,
    origin_context_id: str | None = None,
    private: bool = False,
) -> RoutineRow:
    with _tool_errors():
        return await routine_service.create_routine(
            _env(
                runtime,
                auth,
                origin_context_id=origin_context_id,
                verified_origin=True,
                saving=True,
            ),
            await _private_caller(runtime, auth) if private else _saving_caller(runtime, auth),
            NewRoutine(
                agent_name=agent_name,
                cron_expr=cron_expr,
                timezone=timezone,
                trigger_message=trigger_message,
                enabled=enabled,
                catch_up_policy=catch_up_policy,
                destination_kind=destination_kind,
                destination_id=destination_id,
                private=private,
            ),
        )


async def _list_routines_impl(
    runtime: McpRuntime,
    auth: AuthIdentity,
) -> list[RoutineRow]:
    with _tool_errors():
        return await routine_service.list_routines(_env(runtime, auth), _caller(auth))


async def _get_routine_impl(
    runtime: McpRuntime,
    auth: AuthIdentity,
    *,
    routine_id: UUID,
) -> RoutineRow:
    with _tool_errors():
        return await routine_service.get_routine(_env(runtime, auth), _caller(auth), routine_id)


async def _update_routine_impl(
    runtime: McpRuntime,
    auth: AuthIdentity,
    *,
    routine_id: UUID,
    agent_name: str | None = None,
    cron_expr: str | None = None,
    timezone: str | None = None,
    trigger_message: str | None = None,
    enabled: bool | None = None,
    catch_up_policy: CatchUpPolicy | None = None,
    destination_kind: RoutineDestinationKind | None = None,
    destination_id: str | None = None,
    clear_destination: bool = False,
    private: bool | None = None,
) -> RoutineRow:
    with _tool_errors():
        return await routine_service.update_routine(
            _env(runtime, auth, saving=True),
            await _private_caller(runtime, auth)
            if private is not None
            else _saving_caller(runtime, auth),
            routine_id,
            RoutineChange(
                agent_name=agent_name,
                cron_expr=cron_expr,
                timezone=timezone,
                trigger_message=trigger_message,
                enabled=enabled,
                catch_up_policy=catch_up_policy,
                destination_kind=destination_kind,
                destination_id=destination_id,
                clear_destination=clear_destination,
                private=private,
            ),
        )


async def _delete_routine_impl(
    runtime: McpRuntime,
    auth: AuthIdentity,
    *,
    routine_id: UUID,
) -> DeleteResult:
    with _tool_errors():
        await routine_service.delete_routine(_env(runtime, auth), _caller(auth), routine_id)
    return DeleteResult(deleted=True, routine_id=str(routine_id))


_SANDBOX_PERSON_ONLY = (
    "A routine's sandbox tools are changed by the operator with "
    "`daimon routines sandbox-tools`, the supported way today. This tool does not "
    "accept an agent, an agent in a conversation, an operator token or a legacy "
    "token. Do not retry."
)
_SANDBOX_ADMIN_ONLY = (
    "A routine's sandbox tools are changed by the operator with "
    "`daimon routines sandbox-tools`, the supported way today. This tool accepts "
    "only a live platform admin's own token, which no Daimon surface issues "
    "yet; the routine's owner cannot. Do not retry."
)


async def _sandbox_admin(runtime: McpRuntime, auth: AuthIdentity) -> Subject:
    """The caller, only if they are a person and a Discord Daimon admin right now.

    An allowlist, not a denylist: the token must carry a jti (no legacy
    vault token from before the sweep), must not be an operator token, an
    agent key or an agent in a conversation, and its holder must be a
    verified member and admin of the Discord server on a fresh membership
    read. Any other platform fails closed; the operator uses the CLI there. (Off
    Discord, `watches.fresh_admin` trusts the token's admin claim, but only in an
    attended turn.)
    """
    if (
        auth.token_jti is None
        or auth.is_operator
        or auth.agent_id is not None
        or auth.chat_agent_id is not None
    ):
        record_authz_denial(Action.SET_ROUTINE_SANDBOX_TOOLS, "person_only")
        raise ToolError(_SANDBOX_PERSON_ONLY)
    admin = False
    if (
        auth.admin_for(DelegatedAction.ROUTINES)
        and auth.platform == "discord"
        and auth.platform_user_id is not None
    ):
        live = await resolve_subject(
            runtime.session_factory,
            runtime.membership_resolver,
            tenant_id=auth.tenant_id,
            user_id=auth.platform_user_id,
            require_fresh=True,
            action=DelegatedAction.ROUTINES,
        )
        admin = live.is_admin and live.verified_membership is True
    subject = build_subject(is_admin=admin, platform_user_id=auth.platform_user_id)
    decision = authorize(
        TenantAccessPolicy(), subject=subject, action=Action.SET_ROUTINE_SANDBOX_TOOLS
    )
    if not decision:
        record_authz_denial(Action.SET_ROUTINE_SANDBOX_TOOLS, decision.reason)
        raise ToolError(_SANDBOX_ADMIN_ONLY)
    record_policy_decision(Action.SET_ROUTINE_SANDBOX_TOOLS, "allow")
    return subject


async def _set_routine_sandbox_tools_impl(
    runtime: McpRuntime,
    auth: AuthIdentity,
    *,
    routine_id: UUID,
    enabled: bool,
) -> RoutineRow:
    await _sandbox_admin(runtime, auth)
    viewer = await load_isolation_view(runtime, auth)
    async with runtime.session_factory() as session:
        row = await routines_store.get_routine(session, routine_id, tenant_id=auth.tenant_id)
        moved = row is None and bool(
            await routines_store.migrated_workflows(session, [routine_id], tenant_id=auth.tenant_id)
        )
    if moved:
        raise ToolError(str(RoutineMoved()))
    if row is None or not routine_service.sees_routine(viewer, row):
        raise ToolError(routine_service.NOT_FOUND)

    async def admin_for(_action: DelegatedAction | None) -> bool:
        return True  # `_sandbox_admin` re-checked the live admin above

    actor = FeatureActor(auth.tenant_id, auth.account_id, "chat", auth.platform_user_id, admin_for)
    value = "on" if enabled else "off"
    try:
        pin = (
            await current_pin(
                runtime.client, runtime.session_factory, row, default=runtime.deployment_default
            )
            if enabled
            else None
        )
        await change_sandbox(
            runtime.session_factory,
            runtime.settings,
            actor,
            routine_place(row, auth.platform or ""),
            value=value,
            pin=pin,
        )
    except ChannelChangeRefused as exc:
        raise ToolError(str(exc)) from exc
    return routine_for_reader(row, user_id=auth.platform_user_id)


class MovedTo(BaseModel):
    """The workflow a routine runs as since an admin moved it: it changes there, not here."""

    workflow_id: str
    name: str


class RoutineView(RoutineRow):
    """A routine as the tools return it: its page on the web when there is one, and whether
    it is opted in to built-in sandbox tools, by its own setting or its agent's."""

    private: bool = False
    web_url: WebUrl = None
    sandbox_tools: bool = False
    moved_to: MovedTo | None = None
    became_shared_because_owner_changed: bool = False


async def _views(
    runtime: McpRuntime, auth: AuthIdentity, rows: list[RoutineRow]
) -> list[RoutineView]:
    """`rows` with their drawers, from links resolved once for the whole call."""
    links = await tenant_links(runtime, auth)
    async with runtime.session_factory() as session:
        sandbox = await opted_in_by_many(session, rows, auth.platform or "")
        moved = await routines_store.migrated_workflows(session, [row.id for row in rows])
    return [
        RoutineView.model_validate(row, from_attributes=True).model_copy(
            update={
                "web_url": None if links is None else links.routine(row.id),
                "sandbox_tools": sandbox[row.id] is not None,
                "moved_to": MovedTo(workflow_id=str(moved[row.id][0]), name=moved[row.id][1])
                if row.id in moved
                else None,
            }
        )
        for row in rows
    ]


async def _viewed(runtime: McpRuntime, auth: AuthIdentity, row: RoutineRow) -> RoutineView:
    [view] = await _views(runtime, auth, [row])
    return view


class PrivateJobView(RoutineView):
    """A private job as the tool that saved it returns it, where private jobs are not
    Claude's alone."""

    confirmation: str
    """What to tell its owner, by what its agent's provider lets it read."""


async def saved_view(runtime: McpRuntime, auth: AuthIdentity, row: RoutineRow) -> RoutineView:
    """`row` as the tool that just saved it returns it."""
    view = await _viewed(runtime, auth, row)
    if not row.private or not private_jobs_hosted(runtime.settings):
        return view
    async with runtime.session_factory() as session:
        provider = await agent_native_provider(
            session, tenant_id=row.tenant_id, agent_id=row.agent_id, agent_name=row.agent_name
        )
    told = PRIVATE_JOB_CONFIRMATION if provider is None else PRIVATE_JOB_HOSTED_CONFIRMATION
    return PrivateJobView(**view.model_dump(), confirmation=told)


def register_routines_tools(mcp: FastMCP, runtime: McpRuntime) -> None:
    async def create_routine(  # pyright: ignore[reportUnusedFunction]
        ctx: Context,
        agent_name: str,
        cron_expr: str,
        timezone: str,
        trigger_message: str,
        enabled: bool = True,
        catch_up_policy: CatchUpPolicy = "skip",
        destination_kind: RoutineDestinationKind | None = None,
        destination_id: str | None = None,
        origin_context_id: str | None = None,
        private: Annotated[bool, BeforeValidator(private_boolean)] = False,
    ) -> RoutineView:
        """Create a recurring routine; owner DMs run as unattended live-DM turns.

        Where private jobs are supported, set `private=true` for a job that reads the owner's mail,
        calendar and tasks,
        named document outlines, sheets, slide outlines or closed rooms. It reports
        only to the owner.
        Confirm: "{PRIVATE_JOB_CONFIRMATION}"

        Legacy: prefer the workflow tools (list_workflows, run_workflow).

        Owner-DM routines are scheduled live-DM turns, using the owner's normal
        credentials and DM tool authority in a fresh private scope. They support
        Managed Agents only and run unattended. Calls needing a person are refused,
        and nobody watches intermediate actions. Permitted
        tools retain ordinary DM side-effect risk. Crash and stop guarantees are
        exactly those of live DMs. A slot skips if the owner has a DM turn running.
        Sources must be supported channels or threads in this tenant's guild.
        Reader restrictions still apply to the original thread and its parent.

        ``catch_up_policy`` is ``skip`` (default) or ``run-once`` after downtime.

        ``destination_kind`` (``channel``, ``thread`` or ``dm``) and ``destination_id``
        optionally name where each run's result goes. Channel/thread runs are
        told where; if the agent does not post there itself, Daimon posts its full
        final reply there. Owner-DM runs queue their successful final reply
        privately for the owner. Use the canonical thread identifier returned by
        this platform's read tools, in a channel you are in. Where DM delivery is
        supported, ``dm`` delivers only to the authenticated owner; omit
        ``destination_id`` to derive their user ID. Unsupported destinations are
        refused. Delivery status and failure reasons are returned by list/get.
        A protected channel is refused. Without a destination the
        result is only recorded (``last_result_tail``), as before. A run's
        spend counts toward the destination channel's budget, or without a
        destination the budget of the channel named by ``origin_context_id``
        (this turn's), and a run is skipped while that budget is used up.

        ``agent_name`` MUST be the exact daimon-side display name of an
        existing agent on this tenant (e.g. ``"default"``, ``"daimon-copy"``,
        ``"research-bot"``). It is NOT:

        - a free-text description of the routine
        - a mention, tag fragment, or user handle
        - a routine label or trigger phrase
        - the name of a tool, MCP, or skill

        The tool resolves ``agent_name`` to a live MA agent id at the call
        boundary; an unknown name raises ``ToolError`` and the
        routine is not created. A non-admin may only name the agent they are
        talking to, or the agent the destination channel answers with.

        If you are the calling agent and do not know which agent to bind the
        routine to, DEFAULT to your own name (the one you were addressed as
        in this conversation). Do NOT guess from context — if ambiguous, ask
        the user which agent should own the routine.

        Example: a user says "daimon, create a routine that pings me every
        5 minutes with the message 'ping'". The correct call is
        ``create_routine(agent_name="default", cron_expr="*/5 * * * *",
        timezone="UTC", trigger_message="ping")``.
        """
        auth = await _auth(ctx)
        row = await _create_routine_impl(
            runtime,
            auth,
            agent_name=agent_name,
            cron_expr=cron_expr,
            timezone=timezone,
            trigger_message=trigger_message,
            enabled=enabled,
            catch_up_policy=catch_up_policy,
            destination_kind=destination_kind,
            destination_id=destination_id,
            origin_context_id=origin_context_id,
            private=private,
        )
        return await saved_view(runtime, auth, row)

    create_routine.__doc__ = (create_routine.__doc__ or "").replace(
        "{PRIVATE_JOB_CONFIRMATION}", PRIVATE_JOB_CONFIRMATION
    )
    mcp.add_tool(by_provider(Tool.from_function(create_routine), runtime.settings))

    @mcp.tool
    async def list_routines(ctx: Context) -> list[RoutineView]:  # pyright: ignore[reportUnusedFunction]
        """List the routines you created (an admin sees every routine in the workspace).

        Legacy: prefer the workflow tools (list_workflows, run_workflow).
        """
        auth = await _auth(ctx)
        return await _views(runtime, auth, await _list_routines_impl(runtime, auth))

    @mcp.tool
    async def get_routine(ctx: Context, routine_id: UUID) -> RoutineView:  # pyright: ignore[reportUnusedFunction]
        """Get a routine by id. Raises if not found, cross-tenant, or someone else's and you
        are not an admin.

        Legacy: prefer the workflow tools (list_workflows, run_workflow).
        """
        auth = await _auth(ctx)
        return await _viewed(
            runtime, auth, await _get_routine_impl(runtime, auth, routine_id=routine_id)
        )

    async def update_routine(  # pyright: ignore[reportUnusedFunction]
        ctx: Context,
        routine_id: UUID,
        agent_name: str | None = None,
        cron_expr: str | None = None,
        timezone: str | None = None,
        trigger_message: str | None = None,
        enabled: bool | None = None,
        catch_up_policy: CatchUpPolicy | None = None,
        destination_kind: RoutineDestinationKind | None = None,
        destination_id: str | None = None,
        clear_destination: bool = False,
        private: Annotated[bool | None, BeforeValidator(private_switch)] = None,
    ) -> RoutineView:
        """PATCH-update a routine, including owner-only DM delivery where supported.

        Legacy: prefer the workflow tools (list_workflows, run_workflow).

        Only provided fields are changed.

        Where supported, the owner can say "make it a private job" or "make it a shared job"
        in a turn they started. Set `private` accordingly. For a private job,
        confirm: "{PRIVATE_JOB_CONFIRMATION}"
        Its reads are mail, calendar, tasks, named document outlines, sheets,
        slide outlines and closed rooms; it reports only to the owner.
        If an edit transfers a private job to another owner, it becomes shared.
        Tell the person: "This job became shared because its owner changed."

        ``destination_kind`` + ``destination_id`` set where results go (see
        ``create_routine``); ``clear_destination=true`` removes it, and the
        routine's spend still counts toward the same channel's budget. Saved
        creation-time source channel/thread restrictions survive every edit.
        Legacy routines with unknown provenance keep ordinary destination edits
        but must be recreated from the source channel/thread to select DM delivery.

        ``catch_up_policy`` selects ``skip`` or one coalesced ``run-once`` after downtime.

        ``agent_name`` reassigns the routine to a different daimon-tagged agent;
        the tool resolves it to a live MA agent id at the call boundary.
        """
        auth = await _auth(ctx)
        row = await _update_routine_impl(
            runtime,
            auth,
            routine_id=routine_id,
            agent_name=agent_name,
            cron_expr=cron_expr,
            timezone=timezone,
            trigger_message=trigger_message,
            enabled=enabled,
            catch_up_policy=catch_up_policy,
            destination_kind=destination_kind,
            destination_id=destination_id,
            clear_destination=clear_destination,
            private=private,
        )
        return await saved_view(runtime, auth, row)

    update_routine.__doc__ = (update_routine.__doc__ or "").replace(
        "{PRIVATE_JOB_CONFIRMATION}", PRIVATE_JOB_CONFIRMATION
    )
    mcp.add_tool(by_provider(Tool.from_function(update_routine), runtime.settings))

    @mcp.tool
    async def delete_routine(ctx: Context, routine_id: UUID) -> DeleteResult:  # pyright: ignore[reportUnusedFunction]
        """Delete a routine (hard delete, tenant-scoped).

        Legacy: prefer the workflow tools (list_workflows, run_workflow).
        """
        return await _delete_routine_impl(runtime, await _auth(ctx), routine_id=routine_id)

    @mcp.tool(tags={"admin"})
    async def set_routine_sandbox_tools(  # pyright: ignore[reportUnusedFunction]
        ctx: Context, routine_id: UUID, enabled: bool
    ) -> RoutineView:
        """Turn built-in sandbox tools (bash, file reads and edits and the rest) on or off
        for one routine's own scheduled runs. Admin only.

        Legacy: prefer the workflow tools (list_workflows, run_workflow).

        They are off for every unattended run by default. The supported way today is the
        operator's ``daimon routines sandbox-tools``. This tool accepts only a live platform
        admin's own token, re-checked against the server on each call; no Daimon
        surface issues such a token yet, and the tool is kept for a future admin surface.
        Owning the routine is not enough, and agent keys, agents in a conversation, operator
        tokens, legacy tokens and other platforms are refused. DM routines cannot be opted
        in. Off is the routine's own Off, which also overrides an opt-in for its agent. An
        opt-in covers exactly the routine's current agent version and environment: once
        either changes, runs go without built-ins and the opt-in is cleared. This is the
        routine's own value of the ``routine_sandbox_tools`` setting, so a lock above it
        still wins, and the settings history records each change. It takes effect from
        the routine's next run. Setting the value a routine already has changes nothing.
        ``schedules`` (or ``get_routine`` and ``list_routines``) shows whether it is opted in,
        by its own setting or its agent's, as ``sandbox_tools``. Timers, watches, agent chat,
        ``daimon run`` and checkpoints cannot be opted in.
        """
        auth = await _auth(ctx)
        row = await _set_routine_sandbox_tools_impl(
            runtime, auth, routine_id=routine_id, enabled=enabled
        )
        return await _viewed(runtime, auth, row)
