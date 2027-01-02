"""Post with an agent's Slack header, with pre-reinstall scope fallback."""

from __future__ import annotations

from collections.abc import Callable
from typing import Any, cast

from daimon.core.agent_identity import AgentIdentity
from daimon.core.slack_customize_scope import (
    _NO_CUSTOMIZE_SCOPE as _NO_CUSTOMIZE_SCOPE,  # pyright: ignore[reportPrivateUsage]
)
from daimon.core.slack_customize_scope import (
    missing_customize_scope,
    remember_missing_customize_scope,
)
from daimon.core.turn.output import authorize_output
from slack_sdk.errors import SlackApiError
from slack_sdk.web.async_client import AsyncWebClient
from slack_sdk.web.async_slack_response import AsyncSlackResponse


def _confirmed_agent_header(response: AsyncSlackResponse, name: str) -> bool:
    """Trust Slack's returned message, not acceptance of identity parameters."""
    data = response.data  # pyright: ignore[reportUnknownMemberType, reportUnknownVariableType]
    if not isinstance(data, dict):
        return False
    message = cast(dict[str, object], data).get("message")
    return isinstance(message, dict) and cast(dict[str, object], message).get("username") == name


async def post_as_agent(
    client: AsyncWebClient,
    identity: AgentIdentity | None,
    on_customized: Callable[[bool], None] | None = None,
    before_again: Callable[[], None] | None = None,
    **kwargs: Any,  # noqa: ANN401
) -> AsyncSlackResponse:
    """Retry once as the bot only when Slack explicitly needs customize scope. That is a second
    send: `before_again` is asked right before it, and raises when it may not go out."""
    token = getattr(client, "token", None)
    if identity is None or identity.builtin or missing_customize_scope(token):
        await authorize_output()
        response = await client.chat_postMessage(**kwargs)  # pyright: ignore[reportUnknownMemberType, reportArgumentType]
        if on_customized is not None:
            on_customized(False)
        return response
    custom = {"username": identity.name}
    if identity.avatar_url is not None:
        custom["icon_url"] = identity.avatar_url
    try:
        await authorize_output()
        response = await client.chat_postMessage(**kwargs, **custom)  # pyright: ignore[reportUnknownMemberType, reportArgumentType]
        if on_customized is not None:
            on_customized(_confirmed_agent_header(response, identity.name))
        return response
    except SlackApiError as exc:
        raw_data = exc.response.data  # pyright: ignore[reportUnknownMemberType, reportUnknownVariableType]
        if not isinstance(raw_data, dict):
            raise
        data = cast(dict[str, object], raw_data)
        needed = {scope.strip() for scope in str(data.get("needed", "")).split(",")}
        if data.get("error") != "missing_scope" or "chat:write.customize" not in needed:
            raise
        remember_missing_customize_scope(token)
        await authorize_output()
        if before_again is not None:
            before_again()
        response = await client.chat_postMessage(**kwargs)  # pyright: ignore[reportUnknownMemberType, reportArgumentType]
        if on_customized is not None:
            on_customized(False)
        return response
