"""Teams send_message, create_thread, post_wizard, the GitHub App link and credential cards.

Files go through `_files`: saved to a channel's Files, offered in a 1:1 chat, or
saved over a channel file as its new version (replace_channel_file), which is
authorised as a post to that channel is and only in the channel the calling
turn started in (its verified origin), so a turn never writes to another
channel's files.

The bot is the sender, so a caller could otherwise speak through it in a
conversation they cannot see: the requester's Entra id must be on the target's
roster (the channel's, for a thread), and any failure to confirm that refuses
the post, mirroring the Slack access check. Then the access policy: a protected
channel, or a thread under one, refuses every post.

The credential-request card is rendered by `daimon.core.posted_controls`, the
same renderer the Teams adapter edits it with once the dialog is submitted.
"""

from __future__ import annotations

import re

import httpx
import structlog
from daimon.adapters.mcp.auth.resolver import AuthIdentity
from daimon.adapters.mcp.runtime import McpRuntime
from daimon.adapters.mcp.tools._channel_policy import (
    caller_is_foreign,
    get_verified_origin,
    require_channel_writable,
    turn_origin_place,
)
from daimon.adapters.mcp.tools._file_handles import staged_uploads
from daimon.adapters.mcp.tools._tidy import PostRecord, record_agent_posts
from daimon.adapters.mcp.tools.teams._client import TeamsBotClient
from daimon.adapters.mcp.tools.teams._directory import split_thread
from daimon.adapters.mcp.tools.teams._files import CHANNEL as _CHANNEL
from daimon.adapters.mcp.tools.teams._files import MAX_FILES, post_files, replace_in_channel
from daimon.core.authz import Place
from daimon.core.continuity.messages import ConfigurationChange
from daimon.core.github_app_auth import build_app_install_url
from daimon.core.media.filenames import sanitize_title
from daimon.core.posted_controls import CardState, PostedCard, RefusalReason, card_for_request
from daimon.core.posted_controls.teams_card import build_adaptive_card
from daimon.core.stores.domain import CredentialRequestRow
from daimon.core.teams_sharepoint import file_link, version_of
from daimon.core.teams_threads import conversation_of, is_group_chat
from daimon.core.wizard.render import to_screen
from daimon.core.wizard.spec import WizardSpec
from daimon.core.wizard.state import WizardState
from daimon.core.wizard.teams_card import wizard_card
from fastmcp.exceptions import ToolError
from pydantic import BaseModel, ConfigDict

_log = structlog.get_logger()

# Teams caps a message at about 28 KB; 6,000 four-byte characters stay under it.
_MAX_CONTENT_CHARS = 6_000
# Conversation ids (a:…, 19:…@thread.tacv2;messageid=…) go into URL paths.
GROUP_CHAT_REFUSED = (
    "Teams tools do not reach group chats yet; in one, answer in your reply instead"
)
_CONVERSATION_ID = re.compile(r"[\w:@.;=+-]+")
_NOT_A_MEMBER = (
    "you are not a member of that Teams conversation, or daimon cannot see it, "
    "so nothing was posted"
)


class TeamsMessageRow(BaseModel):
    """A message daimon posted in Teams."""

    model_config = ConfigDict(frozen=True)

    conversation_id: str
    """Where it landed; pass it to send_message to reply in that thread."""
    activity_id: str
    text: str


def _conversation_id(value: str) -> str:
    if not _CONVERSATION_ID.fullmatch(value):
        raise ToolError("channel_id must be a Teams conversation id, e.g. a:… or 19:…@thread.tacv2")
    return conversation_of(value)


def _check_text(content: str) -> None:
    if not content.strip():
        raise ToolError("content must not be empty")
    if len(content) > _MAX_CONTENT_CHARS:
        raise ToolError(
            f"content is over the {_MAX_CONTENT_CHARS:,}-character Teams limit — "
            "shorten it, or send it in parts with several send_message calls"
        )


async def _authorize(
    runtime: McpRuntime, auth: AuthIdentity, conversation_id: str, origin: Place | None = None
) -> TeamsBotClient:
    """The client, once the requester is on the target's roster and it is writable."""
    client = runtime.teams_client
    if client is None:
        raise ToolError("Teams tools are not configured on this server")
    if auth.platform_user_id is None:
        raise ToolError("teams tools require a teams-bound identity")
    if is_group_chat(conversation_id):
        raise ToolError(GROUP_CHAT_REFUSED)
    channel = conversation_id.split(";", 1)[0]
    try:
        is_member = await client.is_member(channel, auth.platform_user_id)
    except (httpx.HTTPError, ValueError) as err:
        raise ToolError(
            "could not confirm you are in that conversation, so nothing was posted"
        ) from err
    if not is_member:
        raise ToolError(_NOT_A_MEMBER)
    await require_channel_writable(
        runtime, auth, channel_id=conversation_id, parent_channel_id=channel, origin=origin
    )
    return client


def _post_failed(err: httpx.HTTPError | ValueError) -> ToolError:
    if isinstance(err, httpx.HTTPStatusError) and err.response.status_code in (403, 404):
        return ToolError("daimon cannot post there — add the app to that team or chat first")
    return ToolError(f"posting to Teams failed ({type(err).__name__})")


async def _teams_send_message_impl(  # pyright: ignore[reportUnusedFunction]  # registered by tools/channels.py
    runtime: McpRuntime,
    auth: AuthIdentity,
    *,
    channel_id: str,
    content: str,
    attachments: list[dict[str, str]] | None = None,
    file_handles: list[str] | None = None,
) -> TeamsMessageRow:
    if attachments:
        raise ToolError("attachments aren't accepted here; post files with file_handles")
    if file_handles and len(file_handles) > MAX_FILES:
        raise ToolError(f"max {MAX_FILES} files per message")
    if content.strip() or not file_handles:
        _check_text(content)
    conversation_id = _conversation_id(channel_id)
    client = await _authorize(runtime, auth, conversation_id)
    staged = (
        await staged_uploads(
            file_handles, session_factory=runtime.session_factory, tenant_id=auth.tenant_id
        )
        if file_handles
        else []
    )
    try:
        if staged:
            activity_id = await post_files(runtime, auth, client, conversation_id, content, staged)
        else:
            activity_id = await client.send(conversation_id, content)
    except (httpx.HTTPError, ValueError) as err:
        raise _post_failed(err) from err
    await _record(runtime, auth, conversation_id, activity_id, content)
    return TeamsMessageRow(conversation_id=conversation_id, activity_id=activity_id, text=content)


class TeamsReplacedFile(BaseModel):
    """A channel file daimon saved a new version of."""

    model_config = ConfigDict(frozen=True)

    name: str
    link: str
    """The link you passed: pass it with `version` to replace the file again."""
    version: str | None
    """The new version; None when SharePoint saved it without saying, so read it again first."""
    markdown: str
    """A markdown line linking the file; put it in your reply, it opens in Office for the web."""


async def _teams_replace_file_impl(  # pyright: ignore[reportUnusedFunction]  # registered by tools/channels.py
    runtime: McpRuntime,
    auth: AuthIdentity,
    *,
    channel_id: str,
    link: str,
    version: str,
    file_handle: str,
    origin_context_id: str | None,
) -> TeamsReplacedFile:
    conversation_id = _conversation_id(channel_id)
    channel = split_thread(conversation_id)[0]
    if not _CHANNEL.fullmatch(channel):
        raise ToolError("only a file in a Teams channel's Files can be replaced")
    origin = await get_verified_origin(runtime, auth, origin_context_id)
    if origin is None:
        raise ToolError(
            "replace_channel_file needs your origin_context_id from turn_controls, so "
            "nothing was changed"
        )
    if origin.parent_channel_id != channel:
        raise ToolError(
            "only a file of the channel this conversation is in can be replaced, so nothing "
            "was changed"
        )
    client = await _authorize(runtime, auth, conversation_id, turn_origin_place(origin))
    [(upload, data)] = await staged_uploads(
        [file_handle], session_factory=runtime.session_factory, tenant_id=auth.tenant_id
    )
    item = await replace_in_channel(
        runtime,
        auth,
        client,
        conversation_id,
        link=link,
        version=version,
        upload=upload,
        content=data,
    )
    name = sanitize_title(item.name or upload.display_filename)
    return TeamsReplacedFile(
        name=name,
        link=link,
        version=version_of(item.e_tag),
        markdown=file_link(name, item.web_url),
    )


async def _record(
    runtime: McpRuntime, auth: AuthIdentity, conversation_id: str, activity_id: str, content: str
) -> None:
    """The executing agent's post, keyed as edit_message and delete_message name it."""
    channel, _ = split_thread(conversation_id)
    await record_agent_posts(
        runtime,
        auth,
        platform="teams",
        posts=[
            PostRecord(
                channel_id=conversation_id,
                message_id=activity_id,
                parent_channel_id=channel if channel != conversation_id else None,
                content=content,
            )
        ],
    )


async def _teams_create_thread_impl(  # pyright: ignore[reportUnusedFunction]  # registered by tools/channels.py
    runtime: McpRuntime, auth: AuthIdentity, *, channel_id: str, content: str
) -> TeamsMessageRow:
    _check_text(content)
    channel = _conversation_id(channel_id)
    if ";" in channel:
        raise ToolError(
            "a new post goes to a channel, not into a thread — pass the channel id "
            "(without ;messageid=), or use send_message to reply in a thread"
        )
    client = await _authorize(runtime, auth, channel)
    try:
        thread_id, activity_id = await client.create_thread(channel, content)
    except (httpx.HTTPError, ValueError) as err:
        raise _post_failed(err) from err
    await _record(runtime, auth, thread_id, activity_id, content)
    return TeamsMessageRow(conversation_id=thread_id, activity_id=activity_id, text=content)


async def _post_teams_wizard_impl(  # pyright: ignore[reportUnusedFunction]  # used by tools/wizard.py
    runtime: McpRuntime, auth: AuthIdentity, *, channel_id: str, spec: WizardSpec, short_id: str
) -> tuple[str, str]:
    """Post a form's first screen; returns (the conversation it lives in, its activity id).

    A bare channel gets a new post, whose thread the form and its turn then live in.
    """
    if any(step.image_handle is not None for step in spec.steps):
        raise ToolError("step images aren't available here; describe the picture in the question")
    conversation_id = _conversation_id(channel_id)
    channel, root = split_thread(conversation_id)
    is_channel = _CHANNEL.fullmatch(channel) is not None
    if not (is_channel or conversation_id.startswith("a:")):
        guest = await caller_is_foreign(runtime, auth)
        raise ToolError(
            "a form goes in a channel or a thread, not a group chat"
            if guest
            else "a form goes in a channel, a thread or a 1:1 chat, not a group chat"
        )
    client = await _authorize(runtime, auth, conversation_id)
    card = wizard_card(to_screen(spec, WizardState(short_id=short_id)))
    try:
        if is_channel and root is None:
            return await client.create_thread_card(channel, card)
        return conversation_id, await client.send_card(conversation_id, card)
    except (httpx.HTTPError, ValueError) as err:
        raise _post_failed(err) from err


async def _post_teams_app_install_link_impl(  # pyright: ignore[reportUnusedFunction]  # used by tools/github_app.py
    runtime: McpRuntime, auth: AuthIdentity, *, channel_id: str, slug: str, purpose: str
) -> str:
    """Post the GitHub App install link as a markdown link; it carries no secret."""
    text = (
        f"{purpose}\n\n[Install the GitHub App]({build_app_install_url(slug)}) to choose the "
        "repos it may read. Installing alone does not connect them to an agent."
    )
    row = await _teams_send_message_impl(runtime, auth, channel_id=channel_id, content=text)
    return row.activity_id


async def _post_teams_credential_card_impl(  # pyright: ignore[reportUnusedFunction]  # used by tools/credential_requests.py
    runtime: McpRuntime,
    auth: AuthIdentity,
    *,
    row: CredentialRequestRow,
    origin: Place | None,
    audience: str | None = None,
) -> str:
    """Post the `requested` card into the request's origin conversation. Returns its id.
    `audience` is who can use its key with Spaces On (`card_for_request`)."""
    conversation_id = conversation_of(row.channel_id)
    client = await _authorize(runtime, auth, conversation_id, origin)
    requested = card_for_request(row, state="requested", audience=audience)
    card = build_adaptive_card(requested, token=row.token)
    try:
        return await client.send_card(conversation_id, card)
    except (httpx.HTTPError, ValueError) as err:
        raise _post_failed(err) from err


async def edit_teams_card_state(
    runtime: McpRuntime,
    *,
    row: CredentialRequestRow,
    state: CardState,
    outcome: ConfigurationChange | None = None,
    refusal: RefusalReason | None = None,
) -> None:
    """Edit one posted card into `state`. Never raises.

    The outcome is already recorded when this runs (a newer form replaced the
    card, or an OAuth callback finished), so a failed edit costs feedback only.
    """
    client = runtime.teams_client
    if client is None or row.posted_message_id is None:
        return
    card = card_for_request(row, state=state, outcome=outcome, refusal=refusal)
    try:
        await client.update_card(
            conversation_of(row.channel_id), row.posted_message_id, build_adaptive_card(card)
        )
    except (httpx.HTTPError, ValueError) as err:
        _log.warning(
            "posted_card.edit_failed", kind=row.kind, state=state, err_type=type(err).__name__
        )


async def post_teams_control_card(
    runtime: McpRuntime, auth: AuthIdentity, *, thread_id: str, card: PostedCard, origin: Place
) -> str:
    """Post a call or switch card into the origin's conversation. Returns its id."""
    conversation_id = conversation_of(thread_id)
    client = await _authorize(runtime, auth, conversation_id, origin)
    try:
        return await client.send_card(conversation_id, build_adaptive_card(card))
    except (httpx.HTTPError, ValueError) as err:
        raise _post_failed(err) from err
