"""Shared session ownership and seal gates for account, agent-chat and hub tools."""

from __future__ import annotations

from collections.abc import Iterator, Mapping, Sequence
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass
from typing import Literal, Protocol

from anthropic.types.beta import BetaManagedAgentsSession
from daimon.adapters.mcp.auth.resolver import AuthIdentity
from daimon.adapters.mcp.runtime import McpRuntime
from daimon.adapters.mcp.tools._authz_facts import mcp_subject
from daimon.adapters.mcp.tools._channel_policy import (
    _UNRESOLVED_READ_MSG,  # pyright: ignore[reportPrivateUsage]
    ChannelReadPolicy,
    load_read_policy,
)
from daimon.core.access_policy import TenantAccessPolicy
from daimon.core.authz import (
    Action,
    SessionFacts,
    Subject,
    Surface,
    authorize,
    build_subject,
    unresolved_reader,
)
from daimon.core.defaults.metadata import (
    MA_METADATA_KEY_ACCOUNT,
    MA_METADATA_KEY_CHANNEL,
    MA_METADATA_KEY_PRIVATE_DM,
    is_private_person_stamp,
    is_private_routine_stamp,
)
from daimon.core.membership_subject import resolve_subject
from daimon.core.native_admins import read_stored_admin
from daimon.core.session_seal import session_facts
from daimon.core.stores.thread_sessions import thread_ids_for_sessions
from fastmcp.exceptions import ToolError


class Stamped(Protocol):
    """A conversation as the seal gates read it: its handle and its origin stamp (a
    Managed Agents session, or an agent chat or channel conversation on another provider)."""

    @property
    def id(self) -> str: ...

    @property
    def metadata(self) -> Mapping[str, str] | None: ...


_SEALED_SESSION_MSG = (
    "this conversation ran in a channel read only from inside: its transcript can only "
    "be read or continued from a conversation inside that channel. Tell the caller. Do not retry."
)


@dataclass(frozen=True)
class _HubAccess:
    subject: Subject
    mode: Literal["read", "continue"]


# Set only by the hub, for every caller (`load_hub_subject`): who is calling
# and which hub action is running -- "read" (list/get/events) or "continue" --
# so the session checks below ask `authorize` on the hub surface. The decision
# itself is `authorize(READ_SESSION / CONTINUE_SESSION)`: an admin may read
# other people's open channel conversations, never a sealed or limited channel's,
# never a private DM, never to continue one. Agent
# keys (agent chat), chat turns and routines never set it.
_HUB_ACCESS: ContextVar[_HubAccess | None] = ContextVar("daimon_hub_access", default=None)

_ADMIN_CONTINUE_REFUSED = (
    "this conversation ran in a channel read only from inside. As an admin you can read it from "
    "here, but continue it in its channel: a follow-up from here would join the "
    "channel's own conversation. Tell the caller. Do not retry."
)


async def load_hub_subject(runtime: McpRuntime, auth: AuthIdentity) -> Subject:
    """Load native admin evidence for a person's own hub login.

    Discord checks fresh membership and admin permissions on every call.
    Other platforms use the role recorded by the person's last platform turn.
    Agent-scoped keys and chat-turn credentials never qualify here.
    """
    if (
        auth.platform_user_id is None
        or auth.chat_agent_id is not None
        or auth.slack_turn_context_id is not None
    ):
        return build_subject(is_admin=False, platform_user_id=auth.platform_user_id)
    if auth.platform == "discord":
        return await resolve_subject(
            runtime.session_factory,
            runtime.membership_resolver,
            tenant_id=auth.tenant_id,
            user_id=auth.platform_user_id,
            require_fresh=True,
        )
    async with runtime.session_factory() as db:
        stored = await read_stored_admin(
            db,
            tenant_id=auth.tenant_id,
            platform=auth.platform,
            account_id=auth.account_id,
            platform_user_id=auth.platform_user_id,
        )
    return stored.subject()


def _hub_request(auth: AuthIdentity) -> tuple[Subject, Surface, Action]:
    """The caller and surface the session checks ask `authorize` about."""
    access = _HUB_ACCESS.get()
    if access is None:
        return mcp_subject(auth), Surface.AGENT_CHAT, Action.READ_SESSION
    action = Action.READ_SESSION if access.mode == "read" else Action.CONTINUE_SESSION
    # The hub calls through a person's own login (it mounts their agent
    # identity), described by `load_hub_subject`.
    return access.subject, Surface.HUB, action


def _session_facts(
    metadata: Mapping[str, str],
    *,
    owned: bool,
    legacy_thread_id: str | None = None,
) -> SessionFacts:
    return session_facts(metadata, owned=owned, legacy_thread_id=legacy_thread_id)


def _hub_reads_as_anyone(
    subject: Subject, metadata: Mapping[str, str], legacy_thread_id: str | None = None
) -> bool:
    return bool(
        authorize(
            TenantAccessPolicy(),
            subject=subject,
            action=Action.READ_SESSION,
            surface=Surface.HUB,
            session=_session_facts(metadata, owned=False, legacy_thread_id=legacy_thread_id),
        )
    )


def _admin_may_read_other(metadata: Mapping[str, str], legacy_thread_id: str | None = None) -> bool:
    """Whether the hub read in progress may open another account's session."""
    access = _HUB_ACCESS.get()
    return (
        access is not None
        and access.mode == "read"
        and _hub_reads_as_anyone(access.subject, metadata, legacy_thread_id)
    )


@contextmanager
def hub_session_access(subject: Subject, mode: Literal["read", "continue"]) -> Iterator[None]:
    """Run the enclosed hub call as `subject` (`load_hub_subject`) on the hub surface."""
    token = _HUB_ACCESS.set(_HubAccess(subject=subject, mode=mode))
    try:
        yield
    finally:
        _HUB_ACCESS.reset(token)


def hub_admin() -> bool:
    """Whether the hub call in progress is a hub admin's, pin-exempt there (`_admit`)."""
    access = _HUB_ACCESS.get()
    return access is not None and access.subject.is_admin


def hub_access_mode() -> Literal["read", "continue"] | None:
    """The hub call in progress (`hub_session_access`), or None off the hub."""
    access = _HUB_ACCESS.get()
    return access.mode if access is not None else None


async def admin_readable_legacy_sessions(
    runtime: McpRuntime, auth: AuthIdentity, sessions: Sequence[BetaManagedAgentsSession]
) -> set[str]:
    """Other members' pre-stamp channel sessions an admin's hub read may open.

    Only inside `hub_session_access(..., "read")`. A session from before the
    channel stamp carries no ``daimon_channel``; a durable thread mapping in
    the caller's tenant (`thread_ids_for_sessions`) shows it is a channel
    conversation all the same. Never a private DM, never a headless session,
    """
    access = _HUB_ACCESS.get()
    # Only a server admin's hub read opens one (`authorize`); skip the lookup otherwise.
    if access is None or access.mode != "read" or not access.subject.is_admin:
        return set()
    by_id = {
        s.id: (s.metadata or {})
        for s in sessions
        if (s.metadata or {}).get(MA_METADATA_KEY_ACCOUNT) != str(auth.account_id)
        and MA_METADATA_KEY_CHANNEL not in (s.metadata or {})
    }
    if not by_id:
        return set()
    async with runtime.session_factory() as db:
        mapped = await thread_ids_for_sessions(
            db, tenant_id=auth.tenant_id, ma_session_ids=list(by_id)
        )
    # A DM scope ("dm:<uuid>") or a Teams personal chat ("a:…") is a private
    # conversation, never a channel one: `authorize` refuses it.
    return {
        sid
        for sid, thread in mapped.items()
        if _admin_may_read_other(by_id[sid], legacy_thread_id=thread)
    }


def session_belongs_to_caller(session: Stamped, auth: AuthIdentity) -> bool:
    """Private transcripts require the exact verified execution grant, not just an account.

    The stamp also protects session mutation: another caller must not drive the
    private session while it holds an active read grant. Missing or malformed
    grants fail closed; admins have no exception for them. Inside a hub read
    `authorize` read admits another account's channel conversation too.
    Discord private scopes carry
    no execution credential, so all MCP session introspection is denied there.
    A signed-in person's stamp opens to that person's hub login, never to a key.
    A routine's private stamp is its owner's own: no grant is needed, and no
    one else's hub read opens it.
    """
    metadata = session.metadata or {}
    if metadata.get(MA_METADATA_KEY_ACCOUNT) != str(auth.account_id):
        # hub read opens it (never a private DM, never to continue).
        return _admin_may_read_other(metadata)
    private = metadata.get(MA_METADATA_KEY_PRIVATE_DM)
    if private is None or is_private_routine_stamp(private):
        # A routine's owner reads its transcript like any of theirs; the seal still applies.
        return True
    if is_private_person_stamp(private):
        # A coding-tool conversation with company data: its person's own hub login only.
        return auth.signed_in_person
    return (
        auth.slack_turn_context_id is not None
        and auth.agent_id is None
        and metadata[MA_METADATA_KEY_PRIVATE_DM] == str(auth.slack_turn_context_id)
    )


def _seal_allows(
    session: Stamped,
    read: ChannelReadPolicy,
    legacy_thread_id: str | None,
    hub: tuple[Subject, Surface, Action],
    owned: bool = True,
) -> bool:
    """Whether the calling turn may see this session under the channel seal.

    A stamped session is judged like a channel read of the channel and thread it
    ran in, against the current policy -- so sealing a channel later covers its
    old conversations -- and one that ran sealed stays inside every id that
    sealed it (`daimon.core.session_seal.seal_ids`) after an unseal: the
    channel, or only the thread when the thread was sealed on its own. An
    unstamped session a thread ran on predates the stamp and its parent channel
    is unknown: while the tenant seals anything it is shown only inside that
    same thread. An unstamped session no thread ran on is a
    headless one and carries no channel content. While a channel is isolated,
    its sessions are shown only to its own agents (`read.agent`), and a call
    held to it is shown only its sessions.
    """
    subject, surface, action = hub
    return bool(
        authorize(
            read.policy,
            subject=subject,
            action=action,
            surface=surface,
            # Only an isolated channel's own agents read its sessions, and a
            # call held to one reads only the sessions that ran there.
            agent=read.agent,
            origin_channel_ids=read.origin_channel_ids,
            origin=read.origin_place,
            session=_session_facts(
                session.metadata or {}, owned=owned, legacy_thread_id=legacy_thread_id
            ),
            # A held credential reads only the sessions that ran in its channel.
            hold=read.hold,
        )
    )


async def _legacy_threads(
    runtime: McpRuntime,
    auth: AuthIdentity,
    read: ChannelReadPolicy,
    sessions: Sequence[Stamped],
    *,
    hub_read: bool = False,
) -> dict[str, str]:
    unstamped = [s.id for s in sessions if MA_METADATA_KEY_CHANNEL not in (s.metadata or {})]
    # A hub read of another account's unstamped session needs its thread too: it
    # is a channel conversation only if a thread ran on it (`authorize`).
    others = hub_read and any(
        (s.metadata or {}).get(MA_METADATA_KEY_ACCOUNT) != str(auth.account_id)
        for s in sessions
        if s.id in unstamped
    )
    if not unstamped or not (read.withholds_hits or others):
        return {}
    async with runtime.session_factory() as db:
        return await thread_ids_for_sessions(db, tenant_id=auth.tenant_id, ma_session_ids=unstamped)


async def sessions_outside_seals[S: Stamped](
    runtime: McpRuntime,
    auth: AuthIdentity,
    sessions: Sequence[S],
    *,
    origin_context_id: str | None = None,
    _read: ChannelReadPolicy | None = None,
) -> list[S]:
    """Drop the sessions whose conversation is sealed away from the calling turn.

    ``origin_context_id`` is the calling turn's origin, checked as the channel
    read tools check it (`load_read_policy`); without one every sealed
    conversation is dropped -- except inside `hub_session_access(..., "read")`,
    where an admin's hub read keeps the caller's own sealed sessions and other
    people's open channel sessions, never another person's sealed one. Only a
    chat turn's own credential can claim an origin:
    an agent key (``agent_id``) runs outside every channel, unless it was minted
    in one (`token_channel_id`), which then counts as its origin. Call after the
    ownership filter.
    """
    if not sessions:
        return []
    hub = _hub_request(auth)
    if auth.agent_id is not None or auth.chat_agent_id is None:
        origin_context_id = None
    read = _read or await load_read_policy(
        runtime, auth, origin_context_id=origin_context_id, resolve_without_seals=True
    )
    legacy = await _legacy_threads(runtime, auth, read, sessions, hub_read=hub[1] is Surface.HUB)
    account = str(auth.account_id)
    return [
        s
        for s in sessions
        if _seal_allows(
            s,
            read,
            legacy.get(s.id),
            hub,
            # Callers filter to the caller's own sessions first; only a hub read
            # keeps another account's, which its seals then decide.
            owned=hub[1] is not Surface.HUB
            or (s.metadata or {}).get(MA_METADATA_KEY_ACCOUNT) == account,
        )
    ]


async def require_session_outside_seals(
    runtime: McpRuntime,
    auth: AuthIdentity,
    session: Stamped,
    *,
    origin_context_id: str | None = None,
) -> None:
    """Refuse a session whose conversation is sealed away from the calling turn.

    Re-evaluated on every call, so a seal added -- or an origin that expired --
    since the conversation started is honoured on the next read or follow-up.
    """
    if auth.agent_id is not None or auth.chat_agent_id is None:
        origin_context_id = None
    read = await load_read_policy(
        runtime, auth, origin_context_id=origin_context_id, resolve_without_seals=True
    )
    if not await sessions_outside_seals(
        runtime, auth, [session], origin_context_id=origin_context_id, _read=read
    ):
        if unresolved_reader(read.policy, read.agent):
            raise ToolError(_UNRESOLVED_READ_MSG)
        access = _HUB_ACCESS.get()
        if (
            access is not None
            and access.mode == "continue"
            and _hub_reads_as_anyone(access.subject, session.metadata or {})
        ):
            raise ToolError(_ADMIN_CONTINUE_REFUSED)
        raise ToolError(_SEALED_SESSION_MSG)


async def source_metadata_readable(
    runtime: McpRuntime,
    auth: AuthIdentity,
    metadata: dict[str, str],
    *,
    origin_context_id: str | None = None,
) -> bool:
    """Source privacy only: callers establish owner/admin authority separately.

    Admin status and the hub's admin transcript exception never bypass source
    privacy here. Private contexts still require their owner's execution grant.

    A relay turn's hold reads no stored output of any session, its own
    included: a compute or job row records no verified id of the turn that
    made it, so none can be told apart from an earlier turn's. Any other hold,
    or none, is judged as before.
    """
    facts = session_facts(metadata, owned=True)
    if facts.private and metadata.get(MA_METADATA_KEY_ACCOUNT) != str(auth.account_id):
        return False
    private = metadata.get(MA_METADATA_KEY_PRIVATE_DM)
    if (
        private is not None
        and not is_private_routine_stamp(private)
        and not (
            auth.slack_turn_context_id is not None
            and auth.agent_id is None
            and private == str(auth.slack_turn_context_id)
        )
    ):
        return False
    if auth.agent_id is not None or auth.chat_agent_id is None:
        origin_context_id = None
    read = await load_read_policy(
        runtime, auth, origin_context_id=origin_context_id, resolve_without_seals=True
    )
    return bool(
        authorize(
            read.policy,
            subject=mcp_subject(auth),
            surface=Surface.AGENT_CHAT,
            action=Action.READ_SESSION,
            agent=read.agent,
            origin_channel_ids=read.origin_channel_ids,
            origin=read.origin_place,
            # 'owned' discharges only READ_SESSION's ownership precondition: act
            # was already decided by long_job_access; source/private checks remain.
            session=facts,
            # Only a relay hold is passed on: it refuses every session. A plain
            # hold keeps its earlier, source-privacy-only check.
            hold=read.hold if read.hold is not None and read.hold.relay else None,
        )
    )
