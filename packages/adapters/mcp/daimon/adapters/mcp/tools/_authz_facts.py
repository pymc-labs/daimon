"""The MCP side of the shared `daimon.core.authz` builders.

Every MCP gate describes its caller with `mcp_subject`, so a field added to
`Subject` (and populated in `daimon.core.authz.build_subject`) reaches every
MCP decision -- admission, configuration, sends, seals, fork -- at once.
`mcp_place` is where an MCP turn runs.
"""

from __future__ import annotations

import logging
from contextvars import ContextVar
from dataclasses import replace

import structlog
from daimon.adapters.mcp.auth.resolver import AuthIdentity, token_channel_id
from daimon.adapters.mcp.runtime import McpRuntime
from daimon.core.admin_actions import DelegatedAction
from daimon.core.agent_lifecycle import AgentCreationRefused
from daimon.core.authz import Action, Place, Subject, build_subject, build_turn_place
from daimon.core.channel_changes import ChannelActor
from daimon.core.security_audit import record_authz_denial
from daimon.core.stores.access_policy import AccessPolicyUnreadable
from daimon.core.stores.answering import resolve_asking_person
from daimon.core.stores.domain import TurnOriginRow
from fastmcp.exceptions import ToolError
from sqlalchemy.exc import SQLAlchemyError

log = structlog.get_logger(__name__)

#: Where the running tool call verifiably started: its turn's channel and thread, set once
#: per call by `CallOriginMiddleware`. Empty for a call with no live turn (a hub or web
#: login, a routine) and for an agent key, which keeps an old origin.
CALL_ORIGIN: ContextVar[frozenset[str]] = ContextVar("daimon_call_origin", default=frozenset())


def origin_proves_presence(auth: AuthIdentity, origin: TurnOriginRow) -> bool:
    """Whether a turn origin proves someone is in that channel now.

    Unattended or resumed work proves nobody is there. A held credential stays in its
    hold. Middleware and every explicit origin use this one check.
    """
    if not origin.attended:
        return False
    return auth.hold is None or auth.hold.contains(
        origin.thread_id or origin.parent_channel_id, origin.parent_channel_id
    )


def mcp_subject(auth: AuthIdentity, *, is_admin: bool = False) -> Subject:
    """The caller as `authorize` sees it.

    ``is_admin`` is the gate's own trusted admin signal (the stored role, the
    hub exemption, the configuration guard's `_trusted_credential`); an
    agent-scoped key is marked so `authorize` never exempts it as an admin. A
    held credential's requester from another organisation is marked a client, which
    forces ``is_admin`` off. Pass the credential's own hold (``auth.hold``) to every
    `authorize` call that can run for it.
    """
    return build_subject(
        is_admin=is_admin,
        platform_user_id=auth.platform_user_id,
        via_agent_key=auth.is_external_agent,
        client=auth.client,
        origin_channel_ids=() if auth.is_external_agent else CALL_ORIGIN.get(),
    )


async def creator_subject(runtime: McpRuntime, auth: AuthIdentity) -> Subject:
    """`mcp_subject` for making a new agent, with the person's standing read now.

    A session started with an agent key, or a login outside a chat, runs on a credential that
    says who the person is, not whether they are still on their server's team. A read that fails
    leaves that not known, which makes no agent."""
    subject = mcp_subject(auth, is_admin=auth.is_admin)
    if auth.platform_user_id is None or auth.platform is None or subject.is_admin or subject.client:
        return subject
    # What the platform says now, or can't say, counts before the stored member list. Teams is
    # asked who its admins are, so no answer there says nothing about the person.
    unknown = auth.absence == "unknown" and auth.platform != "teams"
    if auth.absence == "not_a_member" or unknown:
        return replace(subject, client=True, membership_lookup_failed=unknown)
    try:
        async with runtime.session_factory() as session:
            asking = await resolve_asking_person(
                session,
                tenant_id=auth.tenant_id,
                platform=auth.platform,
                channel_id=None,
                user_id=auth.platform_user_id,
                event_role_ids=auth.answer_role_ids,
            )
        internal = asking.person.internal
    except (AccessPolicyUnreadable, SQLAlchemyError):
        log.exception("agent_creation.standing_not_read", tenant_id=str(auth.tenant_id))
        internal = None
    return replace(subject, client=internal is not True, membership_lookup_failed=internal is None)


def creation_refused(refused: AgentCreationRefused) -> ToolError:
    """An expected refusal: the audit keeps a denial, and the log does not call it an error."""
    record_authz_denial(Action.CREATE_AGENT, refused.reason)
    return ToolError(str(refused), log_level=logging.INFO)


def mcp_place(auth: AuthIdentity) -> Place:
    """Where an MCP turn runs: no channel, or a channel-bound agent key's channel.

    Only the key's own channel: an unbound key, a chat turn's credential and a
    hub login stay outside every channel (`token_channel_id`).
    """
    channel_id = token_channel_id(auth)
    if channel_id is None:
        return Place()
    return build_turn_place(channel_id=channel_id, thread_id=None)


def chat_actor(auth: AuthIdentity, action: DelegatedAction | None = None) -> ChannelActor:
    """The caller as a channel change from chat sees it (`daimon.core.channel_changes`).

    An admin for `action` only; without one, only a platform admin."""
    return ChannelActor(
        tenant_id=auth.tenant_id,
        account_id=auth.account_id,
        subject=mcp_subject(auth, is_admin=auth.admin_for(action)),
        surface="chat",
    )
