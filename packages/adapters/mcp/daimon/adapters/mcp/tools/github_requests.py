"""Turn-bound GitHub access requests and private admin delivery."""

from __future__ import annotations

import functools
import inspect
import uuid
from collections.abc import Awaitable, Callable
from datetime import UTC, datetime
from typing import Literal, cast

import discord
from daimon.adapters.mcp.auth.resolver import AuthIdentity
from daimon.adapters.mcp.runtime import McpRuntime
from daimon.adapters.mcp.tools._channel_policy import turn_origin_place
from daimon.adapters.mcp.tools._ctx import _auth  # pyright: ignore[reportPrivateUsage]
from daimon.adapters.mcp.tools.discord._client import (
    _resolve_channel,  # pyright: ignore[reportPrivateUsage]
    _resolve_member,  # pyright: ignore[reportPrivateUsage]
    rest_client,
)
from daimon.adapters.mcp.tools.discord._visibility import (
    _check_thread_view,  # pyright: ignore[reportPrivateUsage]
)
from daimon.adapters.mcp.tools.github_request_delivery import (
    deliver_personal_denial_card,
    deliver_private_request_card,
    deliver_shared_admin_card,
)
from daimon.adapters.mcp.tools.setup_target import refuse_helper, require_turn_origin
from daimon.adapters.mcp.tools.slack._client import slack_web_client
from daimon.core.access_policy import DM_SCOPE_PREFIX
from daimon.core.card_step import NotShown, as_notice
from daimon.core.db_transient import sqlstate
from daimon.core.features.staged import github_person_mode
from daimon.core.github_person_answers import reach_for_request
from daimon.core.github_person_decisions import PersonState, decide_request, settled_card_text
from daimon.core.github_request_cards import (
    NO_ADMIN_TEXT,
    RequestCard,
    admin_step,
    continuation_card_text,
    dm_admin_step_card,
    requester_card,
)
from daimon.core.github_request_decisions import RETRY_TEXT
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.stores.accounts import key_share_lock_account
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
    added_by_admin,
    get_request,
    list_asker_requests,
    list_server_admin_recipients,
    request_access,
    resume_settled,
)
from daimon.core.stores.github_app_installations import get as get_app_installation
from daimon.core.stores.github_installation_coverage import installation_covers_repo
from daimon.core.stores.github_links import account_link_is_broken, account_link_status
from daimon.core.stores.github_lock_order import acquire_github_locks
from daimon.core.stores.github_personal_links import mint_link
from daimon.core.stores.github_request_actions import SettledWait, settle_wait_before_answer
from daimon.core.stores.turn_origins import get_active_origin
from fastmcp import Context, FastMCP
from fastmcp.exceptions import ToolError
from pydantic import BaseModel, ConfigDict
from slack_sdk.errors import SlackApiError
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
                if isinstance(channel, discord.Thread):
                    await _check_thread_view(client, channel, member, platform_user_id)
                    return True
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
) -> tuple[AuthorizedRepo | None, AgentGrant | None, str | None, Literal["off", "shadow", "on"]]:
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
    mode = await github_person_mode(session, origin.tenant_id, agent_id)
    return connected, grant, linked_login, mode


async def _hold_live_turn(session: AsyncSession, origin: TurnOriginRow) -> None:
    """Refuse a call whose turn has ended, and hold the turn open until this transaction ends.

    A call can wait for GitHub and for locks longer than its turn runs. Its work must not replace
    what a newer turn of the conversation asked for. Asked after the workspace's GitHub locks and
    before the request's; the account goes first, as its deletion takes the account's turns."""
    await key_share_lock_account(session, account_id=origin.account_id)
    live = await get_active_origin(
        session,
        origin_id=origin.id,
        tenant_id=origin.tenant_id,
        account_id=origin.account_id,
        platform=origin.platform,
        now=datetime.now(UTC),
        for_update=True,
    )
    if live is None or live.chat_session_id != origin.chat_session_id:
        raise ToolError("That reply has ended, so nothing was asked. Ask again there.")


async def _settle_wait(
    session: AsyncSession,
    *,
    origin: TurnOriginRow,
    agent_id: uuid.UUID,
    repo_name: str,
    remaining_work: str,
    answer: Literal["ready", "limit", "refused"] | None,
) -> SettledWait:
    assert origin.platform in ("discord", "slack")
    return await settle_wait_before_answer(
        session,
        tenant_id=origin.tenant_id,
        platform=origin.platform,
        thread_id=origin.thread_id,
        requester_account_id=origin.account_id,
        agent_id=agent_id,
        repo_name=repo_name,
        requested_work=remaining_work,
        turn_origin_id=origin.id,
        answer=answer,
    )


async def _starts_in_its_own_reply(
    runtime: McpRuntime, auth: AuthIdentity, origin: TurnOriginRow, settled: SettledWait
) -> GitHubRequestResult:
    """The answer when this turn's request is in the queue: the turn must not do its work."""
    request_id = settled.handed_out
    assert request_id is not None
    # A direct message's card changes when the work starts. Nothing else changes a thread's.
    if settled.now and not origin.thread_id.startswith(DM_SCOPE_PREFIX):

        async def continuing_card() -> RequestCard:
            async with runtime.session_factory() as session:
                request = await get_request(
                    session, tenant_id=origin.tenant_id, request_id=request_id
                )
                assert request is not None
                by_admin = await added_by_admin(session, request)
            return RequestCard(continuation_card_text(request, added_by_admin=by_admin), None)

        await _show_asker_card(runtime, auth, origin, continuing_card, on=request_id, new=False)
    return GitHubRequestResult(
        status="waiting",
        message="This request went through. The work starts in its own reply here.",
        request_id=request_id,
    )


async def _earlier_requests(session: AsyncSession, origin: TurnOriginRow) -> list[AccessRequest]:
    """The asker's waits before this request ends them, for the cards they have already.

    Only those cards need the list, so a failed read takes back its own savepoint, not the
    request that is saved around it."""

    async def step() -> list[AccessRequest]:
        async with session.begin_nested():
            return await list_asker_requests(
                session, tenant_id=origin.tenant_id, account_id=origin.account_id
            )

    found = await as_notice(step, call="github_request.earlier_cards")
    return [] if isinstance(found, NotShown) else found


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
        connected, grant, linked_login, mode = await _main_request_facts(
            session, origin=origin, agent_id=agent_id, repo_name=repo_name
        )
    if mode != expected_mode:
        return None
    own_access = False
    asker_is_admin = auth.admin_for()
    grant_covers = grant is not None and grant.ceiling_access == "write"
    personal_case = grant_covers and not linked_login
    ready = False
    settled = SettledWait()
    if connected is not None and grant_covers and linked_login and runtime.fernet is not None:
        async with runtime.session_factory.begin() as session:
            await acquire_github_locks(
                session, tenant_id=origin.tenant_id, grants=True, workspace="share"
            )
            await _hold_live_turn(session, origin)
            fresh = await _main_request_facts(
                session, origin=origin, agent_id=agent_id, repo_name=repo_name
            )
            if fresh != (connected, grant, linked_login, mode):
                return None
            settled = await _settle_wait(
                session,
                origin=origin,
                agent_id=agent_id,
                repo_name=repo_name,
                remaining_work=remaining_work,
                answer="ready",
            )
        ready = settled.served
        # The answer for an unusable connected repo must not reveal whether it exists.
    in_dm = origin.thread_id.startswith(DM_SCOPE_PREFIX)
    if settled.handed_out is not None:
        return await _starts_in_its_own_reply(runtime, auth, origin, settled)
    if ready:
        if settled.ended is not None:

            def finished_card() -> RequestCard:
                return RequestCard(
                    _ready_text(origin.responder_name) if in_dm else "This request is finished.",
                    None,
                )

            await _show_asker_card(
                runtime, auth, origin, finished_card, on=settled.ended.id, new=False
            )
        return GitHubRequestResult(
            status="ready", message="GitHub access is ready. Continue the request."
        )
    request: AccessRequest | None = None
    earlier: list[AccessRequest] = []
    try:
        async with runtime.session_factory.begin() as session:
            await acquire_github_locks(
                session, tenant_id=origin.tenant_id, grants=True, workspace="share"
            )
            await _hold_live_turn(session, origin)
            fresh = await _main_request_facts(
                session, origin=origin, agent_id=agent_id, repo_name=repo_name
            )
            if fresh != (connected, grant, linked_login, mode):
                return None
            settled = await _settle_wait(
                session,
                origin=origin,
                agent_id=agent_id,
                repo_name=repo_name,
                remaining_work=remaining_work,
                answer=None,
            )
            if settled.handed_out is None:
                earlier = await _earlier_requests(session, origin)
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
                    turn_origin_id=origin.id,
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
    if request is None:
        return await _starts_in_its_own_reply(runtime, auth, origin, settled)
    if origin.platform in ("discord", "slack"):
        for old in earlier:
            if old.id != request.id and (old.thread_id, old.agent_id) == (
                request.thread_id,
                agent_id,
            ):
                await _show_asker_card(
                    runtime,
                    auth,
                    origin,
                    functools.partial(
                        RequestCard,
                        "This request is finished."
                        if repo_name.casefold() in {name.casefold() for name in old.repo_names}
                        else "You asked for another repo instead.",
                        None,
                    ),
                    on=old.id,
                )
    if in_dm and origin.platform == "discord" and request.status == "waiting_github":
        # The card already holds the link to GitHub, which can't be shown again.
        return GitHubRequestResult(
            status="waiting",
            message="The card here still waits for you to confirm on GitHub.",
            request_id=request.id,
        )
    if personal_case:
        if runtime.settings.mcp.app_root_url is None:
            raise ToolError("GitHub linking is unavailable here.")

        async def link_card() -> RequestCard:
            async with runtime.session_factory() as session:
                broken_link = await account_link_is_broken(session, account_id=origin.account_id)
            return (
                RequestCard(
                    settled_card_text("refused"),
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
                    "Link GitHub so Daimon can check that you have access to what this request "
                    "needs.",
                    "Link GitHub",
                    ("Cancel request",),
                )
            )

        shown = await _show_asker_card(runtime, auth, origin, link_card, on=request.id, link=True)
        return GitHubRequestResult(
            status="personal_link",
            message=_link_card_message(origin.platform, shown=shown),
            request_id=request.id,
        )
    return await _deliver_saved_admin_wait(
        runtime,
        auth,
        origin=origin,
        request=request,
        connected=connected,
        grant=grant,
        own_access=own_access,
    )


async def _deliver_saved_admin_wait(
    runtime: McpRuntime,
    auth: AuthIdentity,
    *,
    origin: TurnOriginRow,
    request: AccessRequest,
    connected: AuthorizedRepo | None,
    grant: AgentGrant | None,
    own_access: bool,
) -> GitHubRequestResult:
    """Deliver a saved admin wait using the same card and answer in either mode."""
    assert auth.platform_user_id is not None
    assert origin.platform in ("discord", "slack")
    workspace_id, platform = auth.external_id or "", origin.platform
    asker_is_admin = auth.admin_for()
    in_dm = origin.thread_id.startswith(DM_SCOPE_PREFIX)

    async def show(card: Callable[[], RequestCard]) -> bool:
        return await _show_asker_card(runtime, auth, origin, card, on=request.id)

    if in_dm and request.status == "waiting_github":
        return GitHubRequestResult(
            status="waiting",
            message="The card here still waits for you to confirm on GitHub.",
            request_id=request.id,
        )
    connected_names = (connected.repo_full_name,) if connected is not None else ()
    ability: Literal["write"] = "write"
    if asker_is_admin:
        shown = await show(
            lambda: requester_card(
                request,
                connected_names=connected_names,
                asker_is_admin=True,
                needs_more_ability=grant is not None,
                ability=ability,
                in_dm=in_dm,
            )
        )
        command = "/github connect" if origin.platform == "discord" else "/github"
        return GitHubRequestResult(
            status="waiting",
            message=""
            if shown
            else f"I couldn't show you the GitHub card. Run {command} to add the repo.",
            request_id=request.id,
        )
    if in_dm:
        # Nobody else reads this chat, and Daimon does not message an admin on its own.
        shown = await show(lambda: dm_admin_step_card(request, own_access=own_access))
        step = "The card here says what to ask one for." if shown else admin_step(request)
        return GitHubRequestResult(
            status="no_admin",
            message=f"I haven't asked an admin. {step}",
            request_id=request.id,
        )

    async def ask_admins() -> tuple[bool, bool]:
        """Whether an admin can see the channel, and whether the card for them was posted."""
        recipients = await _admin_recipients(
            runtime,
            tenant_id=origin.tenant_id,
            platform=platform,
            requester_account_id=origin.account_id,
        )
        visible_admins = [
            recipient.platform_user_id
            for recipient in recipients
            if await _can_see_origin(
                runtime,
                platform=platform,
                workspace_id=workspace_id,
                channel_id=request.parent_channel_id,
                platform_user_id=recipient.platform_user_id,
            )
        ]
        posted = await deliver_shared_admin_card(
            runtime,
            tenant_id=origin.tenant_id,
            platform=platform,
            workspace_id=workspace_id,
            request_id=request.id,
            admin_user_ids=visible_admins,
        )
        return bool(visible_admins), posted

    asked = await as_notice(ask_admins, call="github_request.admin_card")
    # Unknown who can see it: the card then says to ask an admin, as when none was told.
    seen, posted = (True, False) if isinstance(asked, NotShown) else asked
    async with runtime.session_factory() as session:
        updated = await get_request(session, tenant_id=origin.tenant_id, request_id=request.id)
    if updated is None:
        raise ToolError("GitHub request disappeared.")
    said = NO_ADMIN_TEXT

    def status_card() -> RequestCard:
        nonlocal said
        card = requester_card(
            updated,
            connected_names=(),
            asker_is_admin=False,
            ability=ability,
            admin_status=(
                "unseen"
                if not seen
                else "recent"
                if posted and updated.admin_notified_at is None
                else None
            ),
        )
        said = card.text
        return card

    await show(status_card)
    if updated.admin_notified_at is not None:
        return GitHubRequestResult(
            status="waiting", message="I've asked an admin.", request_id=request.id
        )
    # No admin was told of this request: the card's own words say why, if it could be built.
    return GitHubRequestResult(status="no_admin", message=said, request_id=request.id)


async def _show_asker_card(
    runtime: McpRuntime,
    auth: AuthIdentity,
    origin: TurnOriginRow,
    card: Callable[[], RequestCard | Awaitable[RequestCard]],
    *,
    on: uuid.UUID,
    link: bool = False,
    new: bool = True,
) -> bool:
    """Show the asker their own card of request `on`; the answer to the agent never waits for it.

    `card` builds it, as part of the step that may fail. `link` mints the sign-in link its button
    opens. Without `new` a Discord direct message only changes a card that is already there."""

    async def step() -> bool:
        assert auth.platform_user_id is not None
        built = card()
        return await deliver_private_request_card(
            runtime,
            tenant_id=origin.tenant_id,
            platform=origin.platform,
            workspace_id=auth.external_id or "",
            request_id=on,
            recipient_account_id=origin.account_id,
            platform_user_id=auth.platform_user_id,
            card=await built if inspect.isawaitable(built) else built,
            link_url=await _sign_in_link(runtime, auth, origin) if link else None,
            poster=(auth, turn_origin_place(origin)) if new else None,
        )

    return await as_notice(step, call="github_request.asker_card") is True


async def _sign_in_link(runtime: McpRuntime, auth: AuthIdentity, origin: TurnOriginRow) -> str:
    root = runtime.settings.mcp.app_root_url
    assert root is not None and auth.platform_user_id is not None
    async with runtime.session_factory.begin() as session:
        return await mint_link(
            session,
            tenant_id=origin.tenant_id,
            account_id=origin.account_id,
            platform=origin.platform,
            platform_user_id=auth.platform_user_id,
            root_url=str(root),
        )


def _ready_text(agent_name: str) -> str:
    return f"✓ GitHub access is ready. {agent_name} is continuing."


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


def _link_card_message(platform: str, *, shown: bool) -> str:
    if shown:
        return "Link your GitHub account from the card here. I'll go on after that."
    home = "/github home" if platform == "discord" else "/github"
    return (
        f"I couldn't show you the card to link GitHub. Run {home} to link your account. "
        "I'll go on after that."
    )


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
    settled = SettledWait()
    earlier: list[AccessRequest] = []
    try:
        async with runtime.session_factory.begin() as session:
            await acquire_github_locks(
                session, tenant_id=origin.tenant_id, grants=True, workspace="share"
            )
            await _hold_live_turn(session, origin)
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
            settled = await _settle_wait(
                session,
                origin=origin,
                agent_id=agent_id,
                repo_name=repo_name,
                remaining_work=remaining_work,
                answer=outcome if outcome in ("ready", "limit", "refused") else None,
            )
            if not settled.served:
                outcome = "admin_wait"
            if settled.handed_out is None and outcome not in ("ready", "limit", "refused"):
                earlier = await _earlier_requests(session, origin)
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
                    turn_origin_id=origin.id,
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
                if origin.thread_id.startswith(DM_SCOPE_PREFIX)
                else str(error),
            )
        raise ToolError(str(error)) from error
    if settled.handed_out is not None:
        return await _starts_in_its_own_reply(runtime, auth, origin, settled)
    if outcome in ("ready", "limit", "refused"):
        retired = settled.ended
        same_repo = retired is not None and repo_name.casefold() in {
            name.casefold() for name in retired.repo_names
        }
        if (
            retired is not None
            and origin.platform in ("discord", "slack")
            and (
                origin.platform == "slack"
                or not origin.thread_id.startswith(DM_SCOPE_PREFIX)
                or outcome != "refused"
                or not same_repo
            )
        ):

            def retired_card() -> RequestCard:
                if not origin.thread_id.startswith(DM_SCOPE_PREFIX):
                    return RequestCard("This request is finished.", None)
                if not same_repo:
                    return RequestCard("You asked for another repo instead.", None)
                if outcome == "ready":
                    return RequestCard(_ready_text(origin.responder_name), None)
                return RequestCard(settled_card_text(outcome), None)

            await _show_asker_card(runtime, auth, origin, retired_card, on=retired.id, new=False)
        if outcome == "ready":
            return GitHubRequestResult(
                status="ready", message="GitHub access is ready. Continue the request."
            )
        if outcome == "limit":
            return GitHubRequestResult(
                status="unavailable",
                message=settled_card_text("limit"),
            )

        async def show_denial() -> None:
            assert auth.platform_user_id is not None
            with_link = origin.platform == "slack" and runtime.settings.mcp.app_root_url is not None
            await deliver_personal_denial_card(
                runtime,
                platform=origin.platform,
                workspace_id=auth.external_id or "",
                parent_channel_id=origin.parent_channel_id,
                thread_id=origin.thread_id,
                platform_user_id=auth.platform_user_id,
                account_id=origin.account_id,
                link_url=await _sign_in_link(runtime, auth, origin) if with_link else None,
                repo_name=repo_name,
                poster=(auth, turn_origin_place(origin)),
                replace_request_id=retired.id if retired is not None and same_repo else None,
            )

        await as_notice(show_denial, call="github_request.denial_card")
        return GitHubRequestResult(
            status="unavailable",
            message="Their GitHub account doesn't have the access this request needs.",
        )
    assert request is not None
    if origin.platform in ("discord", "slack"):
        for old in earlier:
            if old.id != request.id and (old.thread_id, old.agent_id) == (
                request.thread_id,
                agent_id,
            ):
                await _show_asker_card(
                    runtime,
                    auth,
                    origin,
                    lambda: RequestCard("This request was replaced.", None),
                    on=old.id,
                    new=False,
                )
    if outcome == "person_wait":
        needs_link = person in ("no_tie", "broken_sign_in")
        if needs_link and runtime.settings.mcp.app_root_url is None:
            raise ToolError("GitHub linking is unavailable here.")
        shown = await _show_asker_card(
            runtime,
            auth,
            origin,
            lambda: _person_wait_card(person),
            on=request.id,
            link=needs_link,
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
            message=(
                _link_card_message(origin.platform, shown=False)
                if not shown and needs_link
                else _person_wait_message(person)
            ),
        )
    return await _deliver_saved_admin_wait(
        runtime,
        auth,
        origin=origin,
        request=request,
        connected=connected,
        grant=grant,
        own_access=True,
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
        Status `waiting` means: do not do that work in this turn.
        """
        return await request_github_access_impl(
            runtime,
            await _auth(ctx),
            origin_context_id=origin_context_id,
            repo_name=repo_name,
            required_ability="write",
            remaining_work=remaining_work,
        )
