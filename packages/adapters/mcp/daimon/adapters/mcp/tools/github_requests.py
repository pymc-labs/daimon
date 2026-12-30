"""Turn-bound GitHub access requests and private admin delivery."""

from __future__ import annotations

import uuid
from typing import Literal, cast

import discord
import httpx
from daimon.adapters.mcp.auth.resolver import AuthIdentity
from daimon.adapters.mcp.runtime import McpRuntime
from daimon.adapters.mcp.tools._channel_policy import turn_origin_place
from daimon.adapters.mcp.tools._ctx import _auth  # pyright: ignore[reportPrivateUsage]
from daimon.adapters.mcp.tools.discord._client import (
    _resolve_channel,  # pyright: ignore[reportPrivateUsage]
    _resolve_member,  # pyright: ignore[reportPrivateUsage]
    rest_client,
)
from daimon.adapters.mcp.tools.github_request_delivery import (
    deliver_personal_denial_card,
    deliver_private_request_card,
    deliver_shared_admin_card,
)
from daimon.adapters.mcp.tools.setup_target import refuse_helper, require_turn_origin
from daimon.adapters.mcp.tools.slack._client import slack_web_client
from daimon.core.access_policy import DM_SCOPE_PREFIX
from daimon.core.db_transient import sqlstate
from daimon.core.features.staged import github_person_mode
from daimon.core.github_app_session import effective_repo_state
from daimon.core.github_person_answers import reach_for_request
from daimon.core.github_person_decisions import PersonState, decide_request
from daimon.core.github_request_cards import (
    RequestCard,
    admin_step,
    dm_admin_step_card,
    requester_card,
)
from daimon.core.github_request_decisions import RETRY_TEXT
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.stores.domain import TurnOriginRow
from daimon.core.stores.github_access import (
    AgentGrant,
    AuthorizedRepo,
    agent_repository_inventory,
    list_authorized_repos,
    read_person_request_facts,
    read_person_request_facts_in_session,
)
from daimon.core.stores.github_access_requests import (
    AccessRequest,
    AdminRecipient,
    get_request,
    list_asker_requests,
    list_server_admin_recipients,
    request_access,
    resume_settled,
    retire_open_request,
)
from daimon.core.stores.github_app_installations import get as get_app_installation
from daimon.core.stores.github_installation_coverage import installation_covers_repo
from daimon.core.stores.github_links import account_link_is_broken, account_link_status
from daimon.core.stores.github_lock_order import acquire_github_locks
from daimon.core.stores.github_personal_links import mint_link
from fastmcp import Context, FastMCP
from fastmcp.exceptions import ToolError
from pydantic import BaseModel, ConfigDict
from slack_sdk.errors import SlackApiError
from sqlalchemy import text
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import AsyncSession


class GitHubRequestResult(BaseModel):
    model_config = ConfigDict(frozen=True)

    status: Literal["ready", "waiting", "no_admin", "personal_link", "unavailable"]
    message: str
    request_id: uuid.UUID | None = None


async def _can_see_origin(
    runtime: McpRuntime,
    *,
    platform: Literal["discord", "slack"],
    workspace_id: str,
    channel_id: str,
    platform_user_id: str,
) -> bool:
    """Only mention admins who can read the requesting channel."""
    if platform == "slack" and channel_id.startswith("D"):
        return False
    try:
        if platform == "discord":
            if runtime.settings.discord is None:
                return False
            async with rest_client(runtime.settings.discord.bot_token.get_secret_value()) as client:
                _, member = await _resolve_member(client, workspace_id, platform_user_id)
                channel = await _resolve_channel(client, channel_id)
                return not isinstance(channel, discord.DMChannel) and bool(
                    channel.permissions_for(member).view_channel
                )
        client = await slack_web_client(runtime, team_id=workspace_id)
        info = await client.conversations_info(channel=channel_id)  # pyright: ignore[reportUnknownMemberType]
        raw_channel: object = info.get("channel")
        channel = cast("dict[str, object]", raw_channel) if isinstance(raw_channel, dict) else {}
        if not channel:
            return False
        if not channel.get("is_private"):
            return True
        cursor = ""
        while True:
            members = await client.conversations_members(  # pyright: ignore[reportUnknownMemberType]
                channel=channel_id, limit=1000, cursor=cursor or None
            )
            if platform_user_id in (members.get("members") or []):
                return True
            metadata = members.get("response_metadata") or {}
            cursor = str(metadata.get("next_cursor") or "")
            if not cursor:
                return False
    except (discord.HTTPException, SlackApiError, ToolError, ValueError, KeyError):
        return False


async def _admin_recipients(
    runtime: McpRuntime,
    *,
    tenant_id: uuid.UUID,
    platform: Literal["discord", "slack"],
    requester_account_id: uuid.UUID,
) -> list[AdminRecipient]:
    async with runtime.session_factory() as session:
        return await list_server_admin_recipients(
            session,
            tenant_id=tenant_id,
            platform=platform,
            exclude_account_id=requester_account_id,
        )


async def request_github_access_impl(
    runtime: McpRuntime,
    auth: AuthIdentity,
    *,
    origin_context_id: str,
    repo_name: str,
    required_ability: Literal["read", "write"],
    remaining_work: str,
) -> GitHubRequestResult:
    """Request access for the verified asker's unfinished work in this thread."""
    origin = refuse_helper(await require_turn_origin(runtime, auth, origin_context_id))
    if origin.platform not in ("discord", "slack", "teams") or (
        origin.platform != "teams" and auth.platform_user_id is None
    ):
        raise ToolError("GitHub requests aren't available here.")
    agent_id = derive_agent_uuid(
        tenant_id=origin.tenant_id, ma_agent_id=origin.responder_ma_agent_id
    )
    if origin.platform == "teams":
        async with runtime.session_factory() as session:
            mode = await github_person_mode(session, origin.tenant_id, agent_id)
        return GitHubRequestResult(
            status="unavailable",
            message=(
                "Ask an admin to connect your GitHub username."
                if mode == "on"
                else "GitHub access requests aren't available here yet. "
                "An admin for this agent can ask me to connect GitHub here."
            ),
        )
    if len(remaining_work.strip()) < 8:
        raise ToolError("Describe the unfinished work so it can continue after access is ready.")
    for _attempt in range(2):
        async with runtime.session_factory() as session:
            mode = await github_person_mode(session, origin.tenant_id, agent_id)
        if mode == "on":
            result = await _request_as_person(
                runtime,
                auth,
                origin=origin,
                agent_id=agent_id,
                repo_name=repo_name,
                remaining_work=remaining_work,
            )
        else:
            result = await _request_as_main(
                runtime,
                auth,
                origin=origin,
                agent_id=agent_id,
                repo_name=repo_name,
                remaining_work=remaining_work,
                expected_mode=mode,
            )
        if result is not None:
            return result
    return GitHubRequestResult(status="unavailable", message=RETRY_TEXT)


async def _main_request_facts(
    session: AsyncSession, *, origin: TurnOriginRow, agent_id: uuid.UUID, repo_name: str
) -> tuple[
    AuthorizedRepo | None, AgentGrant | None, str | None, bool, Literal["off", "shadow", "on"]
]:
    """Gather the facts main's request path uses, for its read and commit check."""
    known_repos = await list_authorized_repos(
        session, tenant_id=origin.tenant_id, agent_id=agent_id
    )
    known = next(
        (repo for repo in known_repos if repo.repo_full_name.casefold() == repo_name.casefold()),
        None,
    )
    connected = next(
        (
            repo
            for repo in known_repos
            if repo.status == "active" and repo.repo_full_name.casefold() == repo_name.casefold()
        ),
        None,
    )
    installation = (
        await get_app_installation(session, installation_id=known.installation_id)
        if known is not None and known.status == "active"
        else None
    )
    if connected is not None and not installation_covers_repo(
        installation, connected.repo_full_name
    ):
        connected = None
    grant = None
    if connected is not None:
        grant = next(
            (
                row
                for row in await agent_repository_inventory(
                    session, tenant_id=origin.tenant_id, agent_id=agent_id, raw_grants=True
                )
                if row.repo_id == connected.repo_id
            ),
            None,
        )
    linked_login = await account_link_status(session, account_id=origin.account_id)
    broken_link = await account_link_is_broken(session, account_id=origin.account_id)
    mode = await github_person_mode(session, origin.tenant_id, agent_id)
    return connected, grant, linked_login, broken_link, mode


async def _request_as_main(
    runtime: McpRuntime,
    auth: AuthIdentity,
    *,
    origin: TurnOriginRow,
    agent_id: uuid.UUID,
    repo_name: str,
    remaining_work: str,
    expected_mode: Literal["off", "shadow"],
) -> GitHubRequestResult | None:
    assert origin.platform in ("discord", "slack") and auth.platform_user_id is not None
    async with runtime.session_factory() as session:
        connected, grant, linked_login, broken_link, mode = await _main_request_facts(
            session, origin=origin, agent_id=agent_id, repo_name=repo_name
        )
    if mode != expected_mode:
        return None
    own_access = False
    asker_is_admin = auth.admin_for()
    grant_covers = grant is not None and grant.ceiling_access == "write"
    personal_case = grant_covers and not linked_login
    if connected is not None and grant_covers and linked_login and runtime.fernet is not None:
        try:
            state = await effective_repo_state(
                runtime.session_factory,
                tenant_id=origin.tenant_id,
                agent_id=agent_id,
                account_id=origin.account_id,
                config=runtime.settings.github_app,
                fernet=runtime.fernet,
            )
            if f"https://github.com/{connected.repo_full_name}" in state.urls and (
                state.permissions.get(connected.repo_id, {}).get("contents") == "write"
            ):
                async with runtime.session_factory.begin() as session:
                    await acquire_github_locks(
                        session, tenant_id=origin.tenant_id, grants=True, workspace="share"
                    )
                    fresh = await _main_request_facts(
                        session, origin=origin, agent_id=agent_id, repo_name=repo_name
                    )
                    if fresh != (connected, grant, linked_login, broken_link, mode):
                        return None
                return GitHubRequestResult(
                    status="ready", message="GitHub access is ready. Continue the request."
                )
        except (ValueError, httpx.HTTPError):
            if asker_is_admin:
                return GitHubRequestResult(
                    status="unavailable", message="GitHub didn't answer. Try again in a minute."
                )
        # The answer for an unusable connected repo must not reveal whether it exists.
    in_dm = origin.thread_id.startswith(DM_SCOPE_PREFIX)
    try:
        async with runtime.session_factory.begin() as session:
            await acquire_github_locks(
                session, tenant_id=origin.tenant_id, grants=True, workspace="share"
            )
            fresh = await _main_request_facts(
                session, origin=origin, agent_id=agent_id, repo_name=repo_name
            )
            if fresh != (connected, grant, linked_login, broken_link, mode):
                return None
            earlier = await list_asker_requests(
                session, tenant_id=origin.tenant_id, account_id=origin.account_id
            )
            request = await request_access(
                session,
                tenant_id=origin.tenant_id,
                requester_account_id=origin.account_id,
                requester_platform_user_id=auth.platform_user_id,
                platform=origin.platform,
                parent_channel_id=origin.parent_channel_id,
                thread_id=origin.thread_id,
                agent_id=agent_id,
                ma_agent_id=origin.responder_ma_agent_id,
                agent_name=origin.responder_name,
                repo_name=repo_name,
                requested_work=remaining_work,
                required_ability="write",
                is_admin=asker_is_admin,
            )
    except DBAPIError as error:
        if sqlstate(error) in ("40001", "40P01"):
            return None
        raise
    except ValueError as error:
        if str(error) == "Your admins already have requests from you waiting.":
            return GitHubRequestResult(
                status="waiting",
                message="That is all your GitHub requests for today. No admin was asked."
                if in_dm
                else str(error),
            )
        raise ToolError(str(error)) from error
    workspace_id = auth.external_id or ""
    platform_user_id = auth.platform_user_id

    async def show(
        card: RequestCard, *, on: uuid.UUID = request.id, url: str | None = None
    ) -> bool:
        """Show the asker's own card of a request."""
        return await deliver_private_request_card(
            runtime,
            tenant_id=origin.tenant_id,
            platform=origin.platform,
            workspace_id=workspace_id,
            request_id=on,
            recipient_account_id=origin.account_id,
            platform_user_id=platform_user_id,
            card=card,
            link_url=url,
            poster=(auth, turn_origin_place(origin)),
        )

    if in_dm and origin.platform == "discord":
        for old in earlier:
            if old.id != request.id and (old.thread_id, old.agent_id) == (
                request.thread_id,
                agent_id,
            ):
                await show(RequestCard("You asked for another repo instead.", None), on=old.id)
        if request.status == "waiting_github":
            # The card already holds the link to GitHub, which can't be shown again.
            return GitHubRequestResult(
                status="waiting",
                message="The card here still waits for you to confirm on GitHub.",
                request_id=request.id,
            )
    if personal_case:
        root = runtime.settings.mcp.app_root_url
        if root is None:
            raise ToolError("GitHub linking is unavailable here.")
        async with runtime.session_factory.begin() as session:
            url = await mint_link(
                session,
                tenant_id=origin.tenant_id,
                account_id=origin.account_id,
                platform=origin.platform,
                platform_user_id=platform_user_id,
                root_url=str(root),
            )
        card = (
            RequestCard(
                "This GitHub account doesn't have access to what this request needs.",
                "Use another GitHub account",
                ("Cancel request",),
            )
            if linked_login
            else RequestCard(
                "Your GitHub link stopped working. Link again?",
                "Link GitHub",
                ("Cancel request",),
            )
            if broken_link
            else RequestCard(
                "Link GitHub so Daimon can check that you have access to what this request needs.",
                "Link GitHub",
                ("Cancel request",),
            )
        )
        home = "/github home" if origin.platform == "discord" else "/github"
        return GitHubRequestResult(
            status="personal_link",
            message="Link your GitHub account from the card here. I'll go on after that."
            if await show(card, url=url)
            else f"I couldn't show you the card to link GitHub. Run {home} to link your account. "
            "I'll go on after that.",
            request_id=request.id,
        )
    connected_names = (connected.repo_full_name,) if connected is not None else ()
    ability: Literal["write"] = "write"
    if asker_is_admin:
        card = requester_card(
            request,
            connected_names=connected_names,
            asker_is_admin=True,
            needs_more_ability=grant is not None,
            ability=ability,
            in_dm=in_dm,
        )
        command = "/github connect" if origin.platform == "discord" else "/github"
        return GitHubRequestResult(
            status="waiting",
            message=""
            if await show(card)
            else f"I couldn't show you the GitHub card. Run {command} to add the repo.",
            request_id=request.id,
        )
    if in_dm:
        # Nobody else reads this chat, and Daimon does not message an admin on its own.
        shown = await show(dm_admin_step_card(request, own_access=own_access))
        step = "The card here says what to ask one for." if shown else admin_step(request)
        return GitHubRequestResult(
            status="no_admin",
            message=f"I haven't asked an admin. {step}",
            request_id=request.id,
        )
    recipients = await _admin_recipients(
        runtime,
        tenant_id=origin.tenant_id,
        platform=origin.platform,
        requester_account_id=origin.account_id,
    )
    visible_admins = [
        recipient
        for recipient in recipients
        if await _can_see_origin(
            runtime,
            platform=origin.platform,
            workspace_id=workspace_id,
            channel_id=request.parent_channel_id,
            platform_user_id=recipient.platform_user_id,
        )
    ]
    posted = await deliver_shared_admin_card(
        runtime,
        tenant_id=origin.tenant_id,
        platform=origin.platform,
        workspace_id=workspace_id,
        request_id=request.id,
        admin_user_ids=[recipient.platform_user_id for recipient in visible_admins],
    )
    async with runtime.session_factory() as session:
        updated = await get_request(session, tenant_id=origin.tenant_id, request_id=request.id)
    if updated is None:
        raise ToolError("GitHub request disappeared.")
    status_card = requester_card(
        updated,
        connected_names=(),
        asker_is_admin=False,
        ability=ability,
        admin_status=(
            "unseen"
            if not visible_admins
            else "recent"
            if posted and updated.admin_notified_at is None
            else None
        ),
    )
    await show(status_card)
    if updated.admin_notified_at is not None:
        return GitHubRequestResult(
            status="waiting", message="I've asked an admin.", request_id=request.id
        )
    # No admin was told of this request: the card's own words say why.
    return GitHubRequestResult(status="no_admin", message=status_card.text, request_id=request.id)


async def _deliver_admin_wait(
    runtime: McpRuntime,
    auth: AuthIdentity,
    *,
    origin: TurnOriginRow,
    request: AccessRequest,
    connected: AuthorizedRepo | None,
    grant: AgentGrant | None,
) -> GitHubRequestResult:
    assert auth.platform_user_id is not None
    assert origin.platform in ("discord", "slack")
    asker_is_admin = auth.admin_for()
    workspace_id = auth.external_id or ""
    if origin.thread_id.startswith(DM_SCOPE_PREFIX):
        shown = await deliver_private_request_card(
            runtime,
            tenant_id=origin.tenant_id,
            platform=origin.platform,
            workspace_id=workspace_id,
            request_id=request.id,
            recipient_account_id=origin.account_id,
            platform_user_id=auth.platform_user_id,
            card=dm_admin_step_card(request, own_access=True),
            poster=(auth, turn_origin_place(origin)),
        )
        step = "The card here says what to ask one for." if shown else admin_step(request)
        return GitHubRequestResult(
            status="no_admin",
            message=f"I haven't asked an admin. {step}",
            request_id=request.id,
        )
    connected_names = (connected.repo_full_name,) if connected is not None else ()
    ability: Literal["write"] = "write"
    if asker_is_admin:
        card = requester_card(
            request,
            connected_names=connected_names,
            asker_is_admin=True,
            needs_more_ability=grant is not None,
            ability=ability,
        )
        await deliver_private_request_card(
            runtime,
            tenant_id=origin.tenant_id,
            platform=origin.platform,
            workspace_id=workspace_id,
            request_id=request.id,
            recipient_account_id=origin.account_id,
            platform_user_id=auth.platform_user_id,
            card=card,
        )
        return GitHubRequestResult(status="waiting", message="", request_id=request.id)
    recipients = await _admin_recipients(
        runtime,
        tenant_id=origin.tenant_id,
        platform=origin.platform,
        requester_account_id=origin.account_id,
    )
    visible_admins = [
        recipient
        for recipient in recipients
        if await _can_see_origin(
            runtime,
            platform=origin.platform,
            workspace_id=workspace_id,
            channel_id=request.parent_channel_id,
            platform_user_id=recipient.platform_user_id,
        )
    ]
    posted = await deliver_shared_admin_card(
        runtime,
        tenant_id=origin.tenant_id,
        platform=origin.platform,
        workspace_id=workspace_id,
        request_id=request.id,
        admin_user_ids=[recipient.platform_user_id for recipient in visible_admins],
    )
    async with runtime.session_factory() as session:
        updated = await get_request(session, tenant_id=origin.tenant_id, request_id=request.id)
    if updated is None:
        raise ToolError("GitHub request disappeared.")
    status_card = requester_card(
        updated,
        connected_names=(),
        asker_is_admin=False,
        ability=ability,
        admin_status=(
            "unseen"
            if not visible_admins
            else "recent"
            if posted and updated.admin_notified_at is None
            else None
        ),
    )
    await deliver_private_request_card(
        runtime,
        tenant_id=origin.tenant_id,
        platform=origin.platform,
        workspace_id=workspace_id,
        request_id=request.id,
        recipient_account_id=origin.account_id,
        platform_user_id=auth.platform_user_id,
        card=status_card,
    )
    return GitHubRequestResult(
        status="waiting", message="I've asked an admin.", request_id=request.id
    )


def _person_wait_card(state: PersonState) -> RequestCard:
    if state == "no_tie":
        return RequestCard(
            "Link GitHub so Daimon can check that you have access to what this request needs.",
            "Link GitHub",
            ("Cancel request",),
        )
    if state == "broken_sign_in":
        return RequestCard(
            "Your GitHub link stopped working. Link again?",
            "Link GitHub",
            ("Cancel request",),
        )
    return RequestCard("Daimon is checking your GitHub access.", None, ("Cancel request",))


def _person_wait_message(state: PersonState) -> str:
    if state in ("no_tie", "broken_sign_in"):
        return "I've asked them to link GitHub. The request continues when they have."
    return "Still checking their GitHub access. The request continues when the check is done."


async def _request_as_person(
    runtime: McpRuntime,
    auth: AuthIdentity,
    *,
    origin: TurnOriginRow,
    agent_id: uuid.UUID,
    repo_name: str,
    remaining_work: str,
) -> GitHubRequestResult | None:
    reach = await reach_for_request(
        runtime.session_factory,
        runtime.settings,
        runtime.fernet,
        origin.tenant_id,
        agent_id,
        origin.account_id,
        wait=0,
    )
    if reach.mode == "on" and (
        reach.state == "waiting" or reach.state == "known" and not reach.settled
    ):
        reach = await reach_for_request(
            runtime.session_factory,
            runtime.settings,
            runtime.fernet,
            origin.tenant_id,
            agent_id,
            origin.account_id,
            wait=30,
        )
    if reach.mode != "on":
        return await _request_as_main(
            runtime,
            auth,
            origin=origin,
            agent_id=agent_id,
            repo_name=repo_name,
            remaining_work=remaining_work,
            expected_mode=reach.mode,
        )
    facts = await read_person_request_facts(
        runtime.session_factory,
        tenant_id=origin.tenant_id,
        agent_id=agent_id,
        account_id=origin.account_id,
        repo_name=repo_name,
        expected_mode=reach.mode,
        expected_identity=reach.identity,
    )
    if facts.mode != "on":
        return await _request_as_main(
            runtime,
            auth,
            origin=origin,
            agent_id=agent_id,
            repo_name=repo_name,
            remaining_work=remaining_work,
            expected_mode=facts.mode,
        )
    person = facts.person
    connected, grant, own_level = facts.connected, facts.grant, facts.own_level
    outcome = decide_request(
        person=person,
        agent_has_repo=connected is not None and grant is not None,
        workspace_limit=connected.max_access if connected is not None else "write",
        grant_ceiling=grant.ceiling_access if grant is not None else "write",
        own_level=own_level,
    )
    assert origin.platform in ("discord", "slack") and auth.platform_user_id is not None
    request: AccessRequest | None = None
    earlier: list[AccessRequest] = []
    try:
        async with runtime.session_factory.begin() as session:
            await session.execute(text("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ"))
            await acquire_github_locks(
                session, tenant_id=origin.tenant_id, grants=True, workspace="share"
            )
            current_facts = await read_person_request_facts_in_session(
                session,
                tenant_id=origin.tenant_id,
                agent_id=agent_id,
                account_id=origin.account_id,
                repo_name=repo_name,
                expected_mode=reach.mode,
                expected_identity=reach.identity,
            )
            if current_facts != facts:
                return None
            earlier = await list_asker_requests(
                session, tenant_id=origin.tenant_id, account_id=origin.account_id
            )
            if outcome in ("ready", "limit", "refused"):
                await retire_open_request(
                    session,
                    tenant_id=origin.tenant_id,
                    platform=origin.platform,
                    thread_id=origin.thread_id,
                    requester_account_id=origin.account_id,
                    agent_id=agent_id,
                )
            else:
                request = await request_access(
                    session,
                    tenant_id=origin.tenant_id,
                    requester_account_id=origin.account_id,
                    requester_platform_user_id=auth.platform_user_id,
                    platform=origin.platform,
                    parent_channel_id=origin.parent_channel_id,
                    thread_id=origin.thread_id,
                    agent_id=agent_id,
                    ma_agent_id=origin.responder_ma_agent_id,
                    agent_name=origin.responder_name,
                    repo_name=repo_name,
                    requested_work=remaining_work,
                    required_ability="write",
                    is_admin=auth.admin_for(),
                    waits_for="person" if outcome == "person_wait" else None,
                )
    except DBAPIError as error:
        if sqlstate(error) in ("40001", "40P01"):
            return None
        raise
    except ValueError as error:
        if str(error) == "Your admins already have requests from you waiting.":
            return GitHubRequestResult(status="waiting", message=str(error))
        raise ToolError(str(error)) from error
    if outcome in ("ready", "limit", "refused"):
        if outcome == "ready":
            return GitHubRequestResult(
                status="ready", message="GitHub access is ready. Continue the request."
            )
        if outcome == "limit":
            return GitHubRequestResult(
                status="unavailable",
                message=(
                    "This team allows you to read that repository, but not change it. "
                    "Ask an admin to change the team's limit."
                ),
            )
        link_url: str | None = None
        if origin.platform == "slack" and runtime.settings.mcp.app_root_url is not None:
            async with runtime.session_factory.begin() as session:
                link_url = await mint_link(
                    session,
                    tenant_id=origin.tenant_id,
                    account_id=origin.account_id,
                    platform=origin.platform,
                    platform_user_id=auth.platform_user_id,
                    root_url=str(runtime.settings.mcp.app_root_url),
                )
        await deliver_personal_denial_card(
            runtime,
            platform=origin.platform,
            workspace_id=auth.external_id or "",
            parent_channel_id=origin.parent_channel_id,
            thread_id=origin.thread_id,
            platform_user_id=auth.platform_user_id,
            account_id=origin.account_id,
            link_url=link_url,
            repo_name=repo_name,
            poster=(auth, turn_origin_place(origin)),
            replace_request_id=next(
                (
                    old.id
                    for old in earlier
                    if (old.thread_id, old.agent_id) == (origin.thread_id, agent_id)
                ),
                None,
            ),
        )
        return GitHubRequestResult(
            status="unavailable",
            message="Their GitHub account doesn't have the access this request needs.",
        )
    assert request is not None
    if origin.platform == "discord" and origin.thread_id.startswith(DM_SCOPE_PREFIX):
        for old in earlier:
            if old.id != request.id and (old.thread_id, old.agent_id) == (
                request.thread_id,
                agent_id,
            ):
                await deliver_private_request_card(
                    runtime,
                    tenant_id=origin.tenant_id,
                    platform=origin.platform,
                    workspace_id=auth.external_id or "",
                    request_id=old.id,
                    recipient_account_id=origin.account_id,
                    platform_user_id=auth.platform_user_id,
                    card=RequestCard("This request was replaced by the one below.", None),
                )
    if outcome == "person_wait":
        url: str | None = None
        if person in ("no_tie", "broken_sign_in"):
            root = runtime.settings.mcp.app_root_url
            if root is None:
                raise ToolError("GitHub linking is unavailable here.")
            async with runtime.session_factory.begin() as session:
                url = await mint_link(
                    session,
                    tenant_id=origin.tenant_id,
                    account_id=origin.account_id,
                    platform=origin.platform,
                    platform_user_id=auth.platform_user_id,
                    root_url=str(root),
                )
        await deliver_private_request_card(
            runtime,
            tenant_id=origin.tenant_id,
            platform=origin.platform,
            workspace_id=auth.external_id or "",
            request_id=request.id,
            recipient_account_id=origin.account_id,
            platform_user_id=auth.platform_user_id,
            card=_person_wait_card(person),
            link_url=url,
            poster=(auth, turn_origin_place(origin)),
        )
        await resume_settled(
            runtime.session_factory,
            runtime.settings,
            runtime.fernet,
            origin.tenant_id,
            origin.account_id,
        )
        return GitHubRequestResult(
            status="waiting",
            request_id=request.id,
            message=_person_wait_message(person),
        )
    return await _deliver_admin_wait(
        runtime, auth, origin=origin, request=request, connected=connected, grant=grant
    )


def register_github_request_tools(mcp: FastMCP, runtime: McpRuntime) -> None:
    @mcp.tool(tags={"discord", "slack"})  # pyright: ignore[reportArgumentType]
    async def request_github_access(  # pyright: ignore[reportUnusedFunction]
        ctx: Context,
        origin_context_id: str,
        repo_name: str,
        remaining_work: str,
    ) -> GitHubRequestResult:
        """Ask for token access to a repo needed for this agent's current request.

        Use the active turn's origin ID and exactly one owner/repo. Give only the
        unfinished work, so the queued turn will not repeat completed steps.
        The agent has at most one working repo in its filesystem; other granted
        repos are reached by token and cloned by name when asked. Name only
        repos this agent and the person may see.
        Never pass a repo name found in a private chat or by the agent to another person.
        Return the message verbatim only when it is nonempty. A private card
        handles the admin's own request without a public status line.
        """
        return await request_github_access_impl(
            runtime,
            await _auth(ctx),
            origin_context_id=origin_context_id,
            repo_name=repo_name,
            required_ability="write",
            remaining_work=remaining_work,
        )
