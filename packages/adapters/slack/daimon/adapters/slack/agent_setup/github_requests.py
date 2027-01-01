"""Actions on ephemeral Slack GitHub request cards."""

from __future__ import annotations

import json
import uuid
from collections.abc import Awaitable, Callable
from datetime import UTC, datetime, timedelta
from functools import partial
from typing import Any, Final, cast

import structlog
from daimon.adapters.slack.admin import resolve_is_platform_admin
from daimon.adapters.slack.agent_setup.github_card_ui import github_card_blocks
from daimon.adapters.slack.agent_setup.github_link import send_link
from daimon.adapters.slack.blockkit import notice_fields
from daimon.adapters.slack.click_replies import (
    CLICK_REPLY_ERRORS,
    notice_modal,
    open_modal,
    update_modal,
)
from daimon.adapters.slack.credential_submissions import post_ephemeral
from daimon.adapters.slack.interactions import resolve_web_client
from daimon.adapters.slack.runtime import SlackRuntime
from daimon.core.access_policy import DM_SCOPE_PREFIX, real_thread_id
from daimon.core.card_step import as_notice
from daimon.core.dm_access import private_chat_over
from daimon.core.github_connect_cards import (
    ConnectCard,
    connect_button_blocks,
    resolve_connect_card,
)
from daimon.core.github_panel import sync_connect_admin
from daimon.core.github_request_cards import (
    requester_card,
    slack_dm_card_text,
    slack_mrkdwn_escape,
)
from daimon.core.github_request_decisions import (
    WAITING,
    ConnectOrigin,
    RequesterUpdate,
    added_text,
    agent_state,
    approve_connected,
    approve_with_connect,
    choices_now,
    decline,
    refusal_text,
    requester_update,
    review,
    write_requester_card,
)
from daimon.core.ma_identity import derive_tenant_uuid
from daimon.core.stores.domain import PlatformPrincipalRow
from daimon.core.stores.github_access_requests import (
    PERSON_WAIT_ERROR,
    AccessRequest,
    cancel_request,
    dismiss_delivery,
    get_delivery,
    is_person_wait,
    lock_delivery_slot,
    lookup_request,
    record_reposted_requester_card,
)
from daimon.core.stores.github_request_choices import (
    CONNECT_FIRST_TEXT,
    DECISION_LABELS,
    AdminChoices,
    AgentState,
    ConnectFirst,
)
from daimon.core.stores.identity import find_platform_principal
from slack_sdk.web.async_client import AsyncWebClient

log = structlog.get_logger(__name__)

_TITLE: Final = "GitHub access"
#: The review until it is there. It stays when the review can't be read or Slack refuses it.
_CHECKING: Final = (
    "Checking\N{HORIZONTAL ELLIPSIS}\nIf nothing appears, close this window and press Review again."
)


def _decision_button(request_id: uuid.UUID, label: str, decision: str) -> dict[str, Any]:
    # Slack wants each action id once in a row of buttons; the value says what it does.
    return {
        "type": "button",
        "action_id": f"github_request__decision_{decision}",
        "value": f"{request_id}:{decision}",
        "text": {"type": "plain_text", "text": label},
    }


async def _workspace_name(client: AsyncWebClient) -> str | None:
    """The workspace's name, or None when Slack does not give it: never its id."""
    try:
        identity = await client.auth_test()  # pyright: ignore[reportUnknownMemberType]
        name = cast(object, identity.get("team"))  # pyright: ignore[reportUnknownMemberType]
    # The SDK raises the last two for a 200 that is not a JSON object.
    except (*CLICK_REPLY_ERRORS, AttributeError, ValueError):
        return None
    return name if isinstance(name, str) and name else None


async def request_card_text(
    client: AsyncWebClient,
    request: AccessRequest,
    text: str,
    *,
    name: Callable[[], Awaitable[str | None]] | None = None,
    names_repos: bool = False,
) -> str:
    """`text` as a card of `request` says it: in a direct message with its workspace and, unless
    `text` names it (`names_repos`), its repo.

    `name` answers the workspace's name from what the app knows; without it Slack is asked."""
    if not request.thread_id.startswith(DM_SCOPE_PREFIX):
        return text
    server = await (name() if name is not None else _workspace_name(client))
    return slack_dm_card_text(
        text, server=server, repo_names=[] if names_repos else request.repo_names
    )


async def _replace_card(
    client: AsyncWebClient,
    *,
    channel_id: str,
    thread_id: str | None,
    user_id: str,
    text: str,
    error: bool,
) -> None:
    await client.chat_postEphemeral(  # pyright: ignore[reportUnknownMemberType]
        channel=channel_id,
        thread_ts=thread_id,
        user=user_id,
        **notice_fields(text, neutral=not error),
    )


def _review_modal(choices: AdminChoices, *, channel_id: str, message_id: str) -> dict[str, Any]:
    request = choices.request
    metadata = {"request_id": str(request.id), "channel_id": channel_id, "message_id": message_id}
    title = slack_mrkdwn_escape(f"{request.agent_name} needs GitHub access")
    lines = slack_mrkdwn_escape("\n".join(choices.lines()))
    view = notice_modal(title=_TITLE, text=f"*{title}*\n{lines}")
    view |= {"callback_id": "github_request_review", "private_metadata": json.dumps(metadata)}
    if choices.offered:
        buttons = [_decision_button(request.id, DECISION_LABELS[d], d) for d in choices.offered]
        view["blocks"].append({"type": "actions", "elements": buttons})
    return view


async def _replace_modal(
    client: AsyncWebClient,
    payload: dict[str, Any],
    text: str,
    *,
    url: str | None = None,
    card: ConnectCard | None = None,
) -> None:
    view = cast("dict[str, Any]", payload.get("view") or {})
    blocks: list[dict[str, Any]] = [{"type": "section", "text": {"type": "mrkdwn", "text": text}}]
    if url:
        if card is None:
            raise ValueError("GitHub connection card is unavailable")
        connect_blocks = connect_button_blocks(url, card=card)
        actions = next(block for block in connect_blocks if block["type"] == "actions")
        actions["elements"][0]["action_id"] = "github_request__link"
        blocks = connect_blocks
    await client.views_update(  # pyright: ignore[reportUnknownMemberType]
        view_id=str(view.get("id") or ""),
        view={
            "type": "modal",
            "callback_id": "github_request_review",
            "title": {"type": "plain_text", "text": _TITLE},
            "close": {"type": "plain_text", "text": "Close"},
            "private_metadata": str(view.get("private_metadata") or ""),
            "blocks": blocks,
        },
    )


async def update_requester_card(
    runtime: SlackRuntime,
    client: AsyncWebClient,
    *,
    tenant_id: uuid.UUID,
    request_id: uuid.UUID,
    text: str,
    name: Callable[[], Awaitable[str | None]] | None = None,
    can_cancel: bool,
    link_url: str | None = None,
    link_label: str = "Get a new link",
    connect_label: str | None = None,
    names_repos: bool = False,
) -> bool:
    """Post an updated ephemeral requester card at the original conversation. A handled failure
    to post does not stop the decision or queued work.

    `name` as for `request_card_text`: asked only for a person who has a card, and before the
    card's lock is taken."""
    async with runtime.sessionmaker() as session:
        request = await lookup_request(session, request_id=request_id)
        if request is None or request.tenant_id != tenant_id:
            return False
        delivery = await get_delivery(
            session,
            tenant_id=tenant_id,
            request_id=request_id,
            recipient_account_id=request.requester_account_id,
        )
    if delivery is None:
        return False
    text = await request_card_text(client, request, text, name=name, names_repos=names_repos)
    buttons: list[dict[str, Any]] = []
    if link_url:
        buttons.append(
            {
                "type": "button",
                "action_id": "github_personal__open",
                "url": link_url,
                "text": {"type": "plain_text", "text": link_label},
            }
        )
    if connect_label:
        buttons.append(_decision_button(request_id, connect_label, "connect"))
    if can_cancel:
        buttons.append(_decision_button(request_id, "Cancel request", "cancel"))
    blocks = github_card_blocks(text, buttons=buttons)
    thread_ts = real_thread_id(request.thread_id)
    async with runtime.sessionmaker.begin() as session:
        await lock_delivery_slot(
            session, request_id=request_id, recipient_account_id=request.requester_account_id
        )
        try:
            sent = await client.chat_postEphemeral(  # pyright: ignore[reportUnknownMemberType]
                channel=request.parent_channel_id,
                thread_ts=thread_ts,
                user=request.requester_platform_user_id,
                text=text,
                blocks=blocks,
            )
            message_id = sent.get("message_ts") or sent.get("ts")
        # The SDK raises the last two for a 200 that is not a JSON object.
        except (*CLICK_REPLY_ERRORS, AttributeError, ValueError) as err:
            log.info("slack.github_request.card_not_changed", error=str(err))
            return False
        if isinstance(message_id, str) and message_id:
            await record_reposted_requester_card(
                session,
                tenant_id=tenant_id,
                request_id=request_id,
                recipient_account_id=request.requester_account_id,
                message_id=message_id,
            )
    return True


async def show_requester_card(
    runtime: SlackRuntime,
    client: AsyncWebClient,
    *,
    tenant_id: uuid.UUID,
    request_id: uuid.UUID,
) -> None:
    """Make the requester's card say how their request stands now, after someone else decided."""

    async def write(update: RequesterUpdate) -> bool:
        return await update_requester_card(
            runtime,
            client,
            tenant_id=tenant_id,
            request_id=request_id,
            text=update.text,
            can_cancel=update.can_cancel,
        )

    await write_requester_card(runtime.sessionmaker, request_id, write)


async def _ask_to_connect(
    runtime: SlackRuntime,
    client: AsyncWebClient,
    request: AccessRequest,
    account_id: uuid.UUID,
    agent: AgentState,
    update: RequesterUpdate,
) -> bool:
    """The question of an admin's own card, once its repo has to be connected first. It is a new
    card, which takes the place of the pressed one: Slack can't change that."""
    choices = await choices_now(
        runtime.sessionmaker, request_id=request.id, account_id=account_id, agent=agent
    )
    if choices is None or requester_update(choices.request, now=datetime.now(UTC)) != update:
        return True  # It changed since: look again.
    if choices.adds != "connect":
        return False
    in_dm = request.thread_id.startswith(DM_SCOPE_PREFIX)
    own = requester_card(choices.request, choices=choices, in_dm=in_dm)
    text = own.text
    if in_dm:
        title, _, detail = text.partition("\n")
        text = f"{title}\n{CONNECT_FIRST_TEXT} {detail}"
    return await update_requester_card(
        runtime,
        client,
        tenant_id=request.tenant_id,
        request_id=request.id,
        text=text,
        can_cancel=True,
        connect_label=own.primary,
        names_repos=own.names_repos,
    )


async def handle_action(runtime: SlackRuntime, payload: dict[str, Any]) -> None:
    team = cast("dict[str, Any]", payload.get("team") or {})
    user = cast("dict[str, Any]", payload.get("user") or {})
    channel = cast("dict[str, Any]", payload.get("channel") or {})
    message = cast("dict[str, Any]", payload.get("message") or {})
    container = cast("dict[str, Any]", payload.get("container") or {})
    action = cast("dict[str, Any]", (payload.get("actions") or [{}])[0])
    team_id = str(team.get("id") or "")
    user_id = str(user.get("id") or "")
    channel_id = str(channel.get("id") or "")
    message_id = str(container.get("message_ts") or message.get("ts") or "")
    action_id = str(action.get("action_id") or "")
    modal_view = cast("dict[str, Any]", payload.get("view") or {})
    modal = bool(modal_view)
    if modal:
        try:
            metadata = json.loads(str(modal_view.get("private_metadata") or ""))
        except (ValueError, TypeError):
            return
        if not isinstance(metadata, dict):
            return
        metadata = cast("dict[str, object]", metadata)
        channel_id = str(metadata.get("channel_id") or "")
        message_id = str(metadata.get("message_id") or "")
    value = str(action.get("value") or "")
    if action_id == "github_request__review":
        parts = [value, "review"]
    else:
        parts = value.split(":")
        if len(parts) != 2 or parts[1] not in {"approve", "connect", "decline", "hide", "cancel"}:
            return
    try:
        request_id = uuid.UUID(parts[0])
    except ValueError:
        return
    if not team_id or not user_id or not channel_id or not message_id:
        return
    client = await resolve_web_client(runtime, team_id=team_id)
    if client is None:
        return
    tenant_id = derive_tenant_uuid(platform="slack", workspace_id=team_id)
    async with runtime.sessionmaker() as session:
        request = await lookup_request(session, request_id=request_id)
        principal = await find_platform_principal(
            session, tenant_id=tenant_id, platform="slack", external_id=user_id
        )
        delivery = (
            await get_delivery(
                session,
                tenant_id=tenant_id,
                request_id=request_id,
                recipient_account_id=principal.account_id,
            )
            if principal is not None
            else None
        )
    decision = parts[1]
    shared = decision == "review" or modal
    if (
        request is None
        or request.tenant_id != tenant_id
        or request.parent_channel_id != channel_id
        or (
            request.admin_card_message_id != message_id
            if shared
            else principal is None
            or delivery is None
            or delivery.dismissed_at is not None
            or (delivery.message_id is not None and delivery.message_id != message_id)
        )
    ):
        if modal:
            await _replace_modal(client, payload, "This request is unavailable.")
        else:
            await post_ephemeral(
                client,
                channel_id=channel_id,
                user_id=user_id,
                text="This request is unavailable.",
                error=True,
            )
        return

    async def admin_principal() -> PlatformPrincipalRow | None:
        """The presser, whom Slack has just confirmed as an admin, as Daimon knows them."""
        async with runtime.sessionmaker.begin() as session:
            await sync_connect_admin(
                session,
                tenant_id=tenant_id,
                platform="slack",
                platform_user_id=user_id,
                is_platform_admin=True,
            )
            return await find_platform_principal(
                session, tenant_id=tenant_id, platform="slack", external_id=user_id
            )

    if decision == "review":
        if not await resolve_is_platform_admin(client, user_id=user_id, host_team_id=team_id):
            await post_ephemeral(
                client,
                channel_id=channel_id,
                user_id=user_id,
                text="Only a workspace admin can review GitHub requests.",
                error=True,
            )
            return
        # Slack opens a window only within three seconds, and the agent's provider may take longer.
        view_id = await open_modal(
            client,
            trigger_id=str(payload.get("trigger_id") or ""),
            view=notice_modal(title=_TITLE, text=_CHECKING),
        )
        if view_id is None:
            return
        principal = await admin_principal()
        choices = await review(
            runtime.sessionmaker,
            runtime.anthropic,
            request=request,
            account_id=principal.account_id if principal else None,
        )
        if choices is None or choices.closed is not None:
            said = (choices and choices.closed) or "This request is unavailable."
            view = notice_modal(title=_TITLE, text=slack_mrkdwn_escape(said))
        else:
            view = _review_modal(choices, channel_id=channel_id, message_id=message_id)
        await update_modal(client, view_id=view_id, view=view)
        return

    async def respond(
        text: str,
        *,
        url: str | None = None,
        error: bool = False,
        name: Callable[[], Awaitable[str | None]] | None = None,
    ) -> None:
        if modal:
            card = (
                await resolve_connect_card(
                    runtime.sessionmaker,
                    runtime.settings,
                    tenant_id=tenant_id,
                    platform="slack",
                    workspace_id=team_id,
                    agent_name=request.agent_name,
                    agent_id=request.ma_agent_id,
                )
                if url
                else None
            )
            await _replace_modal(client, payload, text, url=url, card=card)
        else:
            await _replace_card(
                client,
                channel_id=channel_id,
                thread_id=real_thread_id(request.thread_id),
                user_id=user_id,
                # A refusal is a notice beside the card; anything else is the card itself.
                text=text if error else await request_card_text(client, request, text, name=name),
                error=error,
            )

    def own_request() -> bool:
        return principal is not None and principal.account_id == request.requester_account_id

    own_card = not modal and own_request()

    async def show_own_card(
        name: Callable[[], Awaitable[str | None]] | None = None,
        *,
        ask: Callable[[RequesterUpdate], Awaitable[bool]] | None = None,
    ) -> bool:
        """After the requester's own press: a notice without a button, which takes no lock. The card
        they pressed stays, and its Cancel button goes on working. `ask` writes the card while the
        request is still open. Answers whether anything was shown."""

        async def write(update: RequesterUpdate) -> bool:
            if update.is_open and ask is not None:
                return await ask(update)
            await respond(update.text, name=name)
            return True

        return await write_requester_card(
            runtime.sessionmaker, request_id, write, asks=ask is not None
        )

    async def show_requesters_card() -> None:
        # Who decides on their own request has the answer where they pressed.
        if not own_request():
            await show_requester_card(runtime, client, tenant_id=tenant_id, request_id=request_id)

    async def unavailable() -> None:
        await respond("This request is unavailable.", error=True)

    async def show_result(text: str) -> None:
        """After a decision: the presser reads what they pressed, and the requester's card says
        how the request stands."""
        if not own_card:
            await respond(text)
        elif not await show_own_card():
            await unavailable()
        await show_requesters_card()

    async def refusal(error: ValueError) -> None:
        await respond(refusal_text(error, reviewed=modal), error=True)

    if principal is None and shared:
        if not await resolve_is_platform_admin(client, user_id=user_id, host_team_id=team_id):
            await respond("Only a workspace admin can approve GitHub requests.", error=True)
            return
        if decision in {"approve", "connect", "decline"} and is_person_wait(request):
            await refusal(ValueError(PERSON_WAIT_ERROR))
            return
        principal = await admin_principal()
    if principal is None:
        return

    if decision == "cancel":
        async with runtime.sessionmaker.begin() as session:
            changed = await cancel_request(
                session,
                tenant_id=tenant_id,
                request_id=request_id,
                account_id=principal.account_id,
            )
        if changed:
            await show_result("Request cancelled.")
        else:
            await respond("This request is unavailable.", error=True)
        return
    async with runtime.sessionmaker() as session:
        over = await private_chat_over(
            session,
            tenant_id=tenant_id,
            account_id=request.requester_account_id,
            platform="slack",
            scope_id=request.thread_id,
        )
    if over is not None:
        await respond(over, error=True)
        return
    if decision == "hide":
        async with runtime.sessionmaker.begin() as session:
            changed = await dismiss_delivery(
                session,
                tenant_id=tenant_id,
                request_id=request_id,
                account_id=principal.account_id,
            )
        await respond(
            "Hidden for you." if changed else "This request is unavailable.", error=not changed
        )
        return
    is_admin = await resolve_is_platform_admin(client, user_id=user_id, host_team_id=team_id)
    if not is_admin:
        await respond("Only a workspace admin can approve GitHub requests.", error=True)
        return
    if decision in {"approve", "connect", "decline"} and is_person_wait(request):
        await refusal(ValueError(PERSON_WAIT_ERROR))
        return
    if decision == "decline":
        try:
            changed = await decline(runtime.sessionmaker, tenant_id=tenant_id, request=request)
        except ValueError as error:
            await refusal(error)
            return
        if not changed:
            await respond("This request is unavailable.", error=True)
            return
        await show_result("Declined.")
        return
    agent = await agent_state(runtime.anthropic, runtime.sessionmaker, request)
    if decision == "approve":
        try:
            changed = await approve_connected(
                runtime.sessionmaker,
                tenant_id=tenant_id,
                request_id=request_id,
                account_id=principal.account_id,
                agent=agent,
            )
        except ValueError as error:
            if own_card and isinstance(error, ConnectFirst):
                # It has no review to open again, so they get the button that works.
                ask = partial(
                    _ask_to_connect, runtime, client, request, principal.account_id, agent
                )
                in_dm = request.thread_id.startswith(DM_SCOPE_PREFIX)  # There the card says it too.
                if not in_dm:
                    await refusal(error)  # First, so that the card has the last word.
                if await show_own_card(ask=ask) or not in_dm:
                    return
            await refusal(error)
            return
        if not changed:
            await respond("This request is unavailable.", error=True)
            return
        await show_result(added_text(request.agent_name))
        return
    try:
        url, changed = await approve_with_connect(
            runtime.sessionmaker,
            settings=runtime.settings,
            tenant_id=tenant_id,
            platform="slack",
            admin_user_id=user_id,
            is_admin=is_admin,
            request_id=request_id,
            account_id=principal.account_id,
            origin=ConnectOrigin(
                workspace_label=str(team.get("name") or team_id),
                requester_label=str(user.get("name") or user_id),
                parent_channel_id=request.parent_channel_id,
                thread_id=request.thread_id,
                followup_token=str(payload.get("response_url") or "") or None,
                followup_expires_at=(
                    datetime.now(UTC) + timedelta(minutes=30)
                    if payload.get("response_url")
                    else None
                ),
            ),
            agent=agent,
        )
    except ValueError as error:
        await refusal(error)
        return
    if not changed:
        await respond("This request is unavailable.", error=True)
        return
    if modal:
        # This update delivers the link itself.
        await respond(WAITING.text, url=url)
    else:
        server: str | None = None
        asked = False

        async def workspace_name() -> str | None:
            nonlocal server, asked
            if not asked:
                asked = True
                server = await _workspace_name(client)
            return server

        # The link the presser waits for comes after this card, with the name it found.
        shown = await as_notice(
            lambda: (
                show_own_card(workspace_name)
                if own_card
                else respond(WAITING.text, name=workspace_name)
            ),
            call="slack.waiting_card",
        )
        async with runtime.sessionmaker() as session:
            saved = await lookup_request(session, request_id=request_id)
        now = None if saved is None else requester_update(saved, now=datetime.now(UTC))
        if own_card and (now is None or not (now.is_open or now == WAITING)):
            # It ended meanwhile, and the card says so: the link is of no use.
            if shown is not True:
                await unavailable()
            return
        await send_link(
            client,
            channel_id=channel_id,
            thread_id=real_thread_id(request.thread_id),
            user_id=user_id,
            url=url,
            dm=(await workspace_name(), ", ".join(request.repo_names))
            if request.thread_id.startswith(DM_SCOPE_PREFIX)
            else None,
            app_root_url=str(runtime.settings.mcp.app_root_url)
            if runtime.settings.mcp.app_root_url
            else None,
        )
    await show_requesters_card()
