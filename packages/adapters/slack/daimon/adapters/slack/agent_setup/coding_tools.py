"""Use an agent from your coding tools: mint, render, revoke.

The Details view's 🧰 button posts an ephemeral carrying a per-agent MCP token
— the `claude mcp add` one-liner, the `.mcp.json` snippet, and a Revoke button
— while the modal stays open. Matching Discord's `mcp_access`, the token is
shown exactly once: it is never logged, never written to channel history, and
never leaves the ephemeral.

Who may mint is `authorize(MINT_CODING_TOKEN)`'s call, re-resolved after the
ack and never read from the rendered view: a workspace admin, or the owner of
this agent (whose key then acts as that owner, never as an admin). A refused
click gets an explanation instead of silence. Revoking is limited
to the account that minted the token. Pressed in a sealed channel, or in one
the agent is pinned to, the token is bound to that channel
(`coding_token_channel`) and its calls run there.
"""

from __future__ import annotations

import datetime as dt
import functools
import uuid
from dataclasses import replace
from typing import Any, Final

import structlog
from daimon.adapters.slack.admin import resolve_is_admin
from daimon.adapters.slack.admin_caller import admin_caller
from daimon.adapters.slack.agent_setup.panel_views import ACTION_REVOKE_TOKEN
from daimon.adapters.slack.agent_setup.read import (
    coding_tools_available,
    load_panel_roster,
    public_mcp_url,
)
from daimon.adapters.slack.blockkit import notice_fields, notice_update_fields
from daimon.adapters.slack.credential_submissions import post_ephemeral
from daimon.adapters.slack.runtime import SlackRuntime
from daimon.core.agent_ownership import owns_agent
from daimon.core.agent_pins import POLICY_UNREADABLE_REFUSAL
from daimon.core.authz import AgentRef, Decision, Subject, build_agent_ref, origin_ids
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.mcp_auth import (
    authorize_coding_token,
    coding_key_ttl_days,
    coding_tool_config,
    mint_agent_mcp_token,
    token_jti,
)
from daimon.core.mux_backend import resource_scope
from daimon.core.mux_compat import retrieve_agent
from daimon.core.native_admins import AdminCaller, load_live_subject
from daimon.core.panel_audit import PanelOp, PanelOutcome, record_panel_write
from daimon.core.permissions import any_agent_rules
from daimon.core.roster import RosterAgent
from daimon.core.slack_mrkdwn import escape_mrkdwn
from daimon.core.stores.access_policy import AccessPolicyUnreadable, load_access_policy
from daimon.core.stores.domain import is_personal_read_row
from daimon.core.stores.identity import get_or_create_platform_principal
from daimon.core.stores.mcp_tokens import get_mcp_token, revoke_mcp_token
from slack_sdk.web.async_client import AsyncWebClient

__all__ = [
    "NEEDS_ADMIN_MESSAGE",
    "handle_coding_tools_click",
    "handle_revoke_token_click",
    "render_coding_tools_message",
]

log = structlog.get_logger()

NOT_CONFIGURED_MESSAGE: Final[str] = (
    "Coding-tool access isn't set up yet. Ask the operator to finish "
    "setup, then try again. Nothing was saved."
)

REVOKE_BUTTON_LABEL: Final[str] = "🗑 Revoke this key"

COPY_NOW_LINE: Final[str] = "Copy this now: the key is shown only once. It acts as you."

TOKEN_REVOKED_MESSAGE: Final[str] = "Key revoked. It stops working now."


#: Minting requires a workspace admin.
NEEDS_ADMIN_MESSAGE: Final[str] = (
    "Only an admin or this agent's owner can make a coding key.\n\n"
    'Ask one of them to open this agent\'s Details and press "Use from your coding tools".'
)


def render_coding_tools_message(
    *,
    agent_name: str,
    public_url: str,
    jwt: str,
    jti: uuid.UUID,
    channel_id: str | None = None,
) -> tuple[str, list[dict[str, Any]]]:
    """Build the ephemeral's fallback text and blocks for one minted token.

    Same two artifacts as Discord's `render_mcp_config`, each in its own fenced
    block so one tap copies exactly that block: the CLI one-liner first (most
    people just run it), then the `.mcp.json` snippet. The key name is
    `daimon-<agent-name>` so several agents namespace cleanly in one config
    file.

    The fallback text deliberately carries no token — it is what Slack shows in
    a notification preview. `channel_id` names the channel a bound token runs in.
    """
    cli_oneliner, mcp_json_block = coding_tool_config(
        agent_name=agent_name, public_url=public_url, jwt=jwt
    )
    body = [COPY_NOW_LINE]
    if channel_id is not None:
        body.append(f"It runs in <#{channel_id}>, with that channel's rules and budget.")
    blocks: list[dict[str, Any]] = [
        {
            "type": "section",
            "text": {
                "type": "mrkdwn",
                "text": f"*Use {escape_mrkdwn(agent_name)} from your coding tools*",
            },
        },
        {"type": "section", "text": {"type": "mrkdwn", "text": "\n\n".join(body)}},
        {
            "type": "section",
            "text": {"type": "mrkdwn", "text": f"*Run this:*\n```\n{cli_oneliner}\n```"},
        },
        {
            "type": "section",
            "text": {
                "type": "mrkdwn",
                "text": f"*Or paste into `.mcp.json`:*\n```\n{mcp_json_block}\n```",
            },
        },
        {
            "type": "actions",
            "elements": [
                {
                    "type": "button",
                    "action_id": ACTION_REVOKE_TOKEN,
                    "style": "danger",
                    "text": {"type": "plain_text", "text": REVOKE_BUTTON_LABEL, "emoji": True},
                    "value": str(jti),
                }
            ],
        },
    ]
    text = f"Use {agent_name} from your coding tools. {COPY_NOW_LINE}"
    return text, blocks


async def handle_coding_tools_click(
    runtime: SlackRuntime,
    client: AsyncWebClient,
    *,
    team_id: str,
    tenant_id: uuid.UUID,
    agent_name: str,
    channel_id: str,
    user_id: str,
    trigger_id: str,
) -> None:
    """Mint a per-agent MCP token and post it to the clicker, modal untouched.

    `trigger_id` is accepted and unused on purpose: this reply is an ephemeral
    rather than a pushed view, so the open Details modal stays where it is.
    """
    del trigger_id  # the reply is an ephemeral; the modal stack is not touched
    public_url = public_mcp_url(runtime)
    jwt_secret = runtime.settings.mcp.jwt_secret
    if not coding_tools_available(runtime) or public_url is None or jwt_secret is None:
        await post_ephemeral(
            client,
            channel_id=channel_id or user_id,
            user_id=user_id,
            text=NOT_CONFIGURED_MESSAGE,
            error=True,
        )
        return

    is_admin = await resolve_is_admin(client, user_id=user_id, host_team_id=team_id, action=None)
    async with runtime.sessionmaker() as session:
        roster = await load_panel_roster(
            session,
            runtime.anthropic,
            tenant_id=tenant_id,
            channel_id=channel_id or None,
            thread_id=None,
            default=runtime.deployment_default,
            is_admin=True,
            records=runtime.sessionmaker,
        )
    target = next((row for row in roster.rows if row.name == agent_name), None)
    if target is None:
        await post_ephemeral(
            client,
            channel_id=channel_id or user_id,
            user_id=user_id,
            text=(
                f"`{agent_name}` is no longer available — it may have been deleted. "
                "Reopen /agent-setup for the current list."
            ),
            error=True,
        )
        return

    account_id = await _resolve_actor_account_id(runtime, tenant_id=tenant_id, user_id=user_id)
    try:
        decision, bound_channel_id, subject = await _authorize_mint(
            runtime,
            tenant_id=tenant_id,
            channel_id=channel_id or None,
            target=target,
            account_id=account_id,
            caller=await admin_caller(client, user_id=user_id),
        )
    except AccessPolicyUnreadable:
        await post_ephemeral(
            client,
            channel_id=channel_id or user_id,
            user_id=user_id,
            text=POLICY_UNREADABLE_REFUSAL,
            error=True,
        )
        return
    if not decision:
        log.info(
            "slack.coding_tools.refused_non_admin",
            team_id=team_id,
            agent_name=agent_name,
            reason=decision.reason,
        )
        await post_ephemeral(
            client,
            channel_id=channel_id or user_id,
            user_id=user_id,
            text=NEEDS_ADMIN_MESSAGE,
            error=True,
        )
        await _audit(
            runtime,
            tenant_id=tenant_id,
            user_id=user_id,
            op="coding_token_mint",
            outcome="denied",
            reason=f"authz:{decision.reason}",
        )
        return
    agent_id = derive_agent_uuid(tenant_id=tenant_id, ma_agent_id=target.ma_agent_id)
    async with runtime.sessionmaker() as session, session.begin():
        token = await mint_agent_mcp_token(
            session,
            account_id=account_id,
            tenant_id=tenant_id,
            agent_id=agent_id,
            label=agent_name,
            secret=jwt_secret.get_secret_value().encode(),
            now=dt.datetime.now(dt.UTC),
            ttl_days=coding_key_ttl_days(subject),
            platform="slack" if bound_channel_id is not None else None,
            channel_id=bound_channel_id,
            purpose="coding",
        )
    jti = token_jti(token)
    log.info(
        "slack.coding_tools.minted",
        team_id=team_id,
        agent_name=agent_name,
        jti=str(jti),
        bound_channel_id=bound_channel_id,
        is_server_admin=is_admin,
        # The token value itself is never logged.
    )

    text, blocks = render_coding_tools_message(
        agent_name=agent_name,
        public_url=public_url,
        jwt=token,
        jti=jti,
        channel_id=bound_channel_id,
    )
    await client.chat_postEphemeral(  # pyright: ignore[reportUnknownMemberType]  # slack_sdk **kwargs: Unknown
        channel=channel_id or user_id,
        user=user_id,
        text=text,
        blocks=blocks,
    )
    await _audit(
        runtime,
        tenant_id=tenant_id,
        user_id=user_id,
        op="coding_token_mint",
        outcome="allowed",
        reason="completed",
        jti=jti,
    )


async def handle_revoke_token_click(
    runtime: SlackRuntime,
    client: AsyncWebClient,
    *,
    tenant_id: uuid.UUID,
    jti: uuid.UUID,
    user_id: str,
    response_url: str,
) -> None:
    """Revoke a token for the account that minted it, and say so in place.

    `client` is accepted for signature parity with the other handlers; every
    reply here goes back through `response_url`, which addresses the ephemeral
    the button lives on without needing a channel id.
    """
    del client  # every reply on this path is addressed by response_url
    audit = functools.partial(
        _audit, runtime, tenant_id=tenant_id, user_id=user_id, op="coding_token_revoke", jti=jti
    )
    account_id = await _resolve_actor_account_id(runtime, tenant_id=tenant_id, user_id=user_id)
    async with runtime.sessionmaker() as session:
        row = await get_mcp_token(session, jti=jti)
    if (
        row is None
        or is_personal_read_row(row)
        or row.tenant_id != tenant_id
        or row.account_id != account_id
    ):
        log.info("slack.coding_tools.revoke_refused", jti=str(jti))
        await _respond(
            runtime,
            response_url,
            text="Only the person who minted this token can revoke it.",
            replace_original=False,
            error=True,
        )
        await audit(outcome="denied", reason="not_minter")
        return

    async with runtime.sessionmaker() as session, session.begin():
        revoked = await revoke_mcp_token(session, jti=jti, now=dt.datetime.now(dt.UTC))
    if revoked is None:
        await _respond(
            runtime,
            response_url,
            text="That token was already revoked.",
            replace_original=True,
            error=True,
        )
        await audit(outcome="error", reason="already_revoked")
        return
    log.info("slack.coding_tools.revoked", jti=str(jti))
    await audit(outcome="allowed", reason="completed")
    await _respond(
        runtime, response_url, text=TOKEN_REVOKED_MESSAGE, replace_original=True, error=False
    )


async def _audit(
    runtime: SlackRuntime,
    *,
    tenant_id: uuid.UUID,
    user_id: str,
    op: PanelOp,
    outcome: PanelOutcome,
    reason: str,
    jti: uuid.UUID | None = None,
) -> None:
    await record_panel_write(
        runtime.sessionmaker,
        tenant_id=tenant_id,
        platform="slack",
        platform_user_id=user_id,
        op=op,
        outcome=outcome,
        reason=reason,
        token_kind="agent",
        token_jti=jti,
    )


async def _authorize_mint(
    runtime: SlackRuntime,
    *,
    tenant_id: uuid.UUID,
    channel_id: str | None,
    target: RosterAgent,
    account_id: uuid.UUID,
    caller: AdminCaller,
) -> tuple[Decision, str | None, Subject]:
    """Whether the caller may mint here, the channel the token is bound to, and who they are.

    The caller is an admin, or the live owner of this agent. The agent is read
    from the provider only under a pin.
    """
    async with runtime.sessionmaker() as session:
        policy = await load_access_policy(session, tenant_id=tenant_id)
        subject = await load_live_subject(
            session,
            tenant_id=tenant_id,
            platform="slack",
            caller=caller,
            action=None,
        )
        # The panel's own channel is where the press came from (never a pick).
        subject = replace(subject, origin_channel_ids=origin_ids(channel_id))
        owned = not subject.is_admin and await owns_agent(
            session,
            tenant_id=tenant_id,
            ma_agent_id=target.ma_agent_id,
            account_id=account_id,
        )
    agent = AgentRef.of(target.name)
    if channel_id is not None and any_agent_rules(policy):
        ma_agent = await retrieve_agent(
            runtime.anthropic,
            target.ma_agent_id,
            scope=resource_scope(tenant_id=str(tenant_id)),
            records=runtime.sessionmaker,
        )
        agent = build_agent_ref(ma_agent.name, ma_agent.metadata, target.name)
    decision, bound_channel_id = authorize_coding_token(
        policy, subject=subject, agent=agent, channel_id=channel_id, owned_by_caller=owned
    )
    return decision, bound_channel_id, subject


async def _respond(
    runtime: SlackRuntime, response_url: str, *, text: str, replace_original: bool, error: bool
) -> None:
    """Answer the click on its own message via Slack's response_url, as a notice card."""
    if not response_url:
        return
    fields = (notice_update_fields if replace_original else notice_fields)(text, neutral=not error)
    await runtime.http_client.post(
        response_url,
        json={"replace_original": replace_original, **fields},
    )


async def _resolve_actor_account_id(
    runtime: SlackRuntime, *, tenant_id: uuid.UUID, user_id: str
) -> uuid.UUID:
    """The clicker's account, minted on first sight, for attribution."""
    async with runtime.sessionmaker() as session, session.begin():
        principal = await get_or_create_platform_principal(
            session,
            platform="slack",
            external_id=user_id,
            tenant_id=tenant_id,
        )
    return principal.account_id
