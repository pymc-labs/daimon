"""Every change to a connection, and who may make it.

Each function takes an `Actor` and answers with an outcome a route or a chat tool can show:
`Done` or `Refused` (plain words ending in what to do). Everything applies at once. Whoever added
a connection manages it, and so do admins: they share it, stop sharing it, pause and remove it.
Whoever has an admin's power over it (`rules_over`: an admin, and whoever added it while on the
team) also says what a tool may do, whether everyone may use it without a question, whether
people from outside may and which channels it works in.
"""

from __future__ import annotations

import uuid
from collections.abc import Collection, Mapping, Sequence
from datetime import datetime
from typing import Final, Literal, cast

import structlog
from anthropic.types.beta import BetaManagedAgentsAgent
from daimon.core.channel_ids import InvalidChannelId, normalize_channel_id
from daimon.core.config import McpIdentitySettings
from daimon.core.connections.access import (
    agent_share_refusal,
    list_shares,
    on_the_team_in,
    set_space_entry,
    shares_of,
)
from daimon.core.connections.declared import looks_declared, mixes_alphabets, within
from daimon.core.connections.model import (
    GONE,
    NOT_YOURS,
    Actor,
    Audience,
    Deps,
    Done,
    Level,
    Outcome,
    Person,
    Refused,
    SignIn,
    free_key,
    keys_missing,
    lists_per_person,
    manages,
    may_resume,
    power_refusal,
)
from daimon.core.connections.moved import taken_keys
from daimon.core.connections.people import NO_SPACE_MEMBERS, SPACE_MEMBERS
from daimon.core.connections.review import INSTRUCTIONS, Listed, kept_notes
from daimon.core.continuity.continuation import record_input_continuation
from daimon.core.defaults.mcp_merge import get_reserved_mcp_rejection
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.mcp_oauth.urls import McpUrlError, assert_public_https_url
from daimon.core.mcp_server_url import same_mcp_url
from daimon.core.stores import connection_approvals, connection_consents
from daimon.core.stores import connections as store
from daimon.core.stores.access_policy import (
    AccessPolicyUnreadable,
    PolicyBusyError,
    PolicyMovedOn,
)
from daimon.core.stores.accounts import get_account
from daimon.core.stores.connections import (
    ConnectionRow,
    ConnectionTaken,
    ShareRow,
)
from daimon.core.stores.connector_tokens import delete_connector_tokens_for_agent
from daimon.core.stores.domain import ChatPlatform, CredentialRequestRow
from daimon.core.stores.identity import list_principals_by_external_ids, platform_external_ids
from daimon.core.stores.security_audit import append_event
from daimon.core.stores.spaces import space_ids
from daimon.core.stores.tenants import get_tenant
from daimon.core.tool_safety import get_mcp_server_name_rejection
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

log = structlog.get_logger(__name__)

ConnectionStatus = Literal["ready", "needs_key", "paused", "withdrawn"]

SPACES_ONLY: Final = "This connection can only be shared with a Space."
OUTSIDE_TOO: Final = "Shared. People from outside can use it too, where they read."
ONLY_THE_TEAM: Final = "Only the team can share with everyone. Ask an admin."
ADMIN_PAUSED: Final = "An admin paused this connection. Ask an admin to turn it on again."
_BUSY: Final = "The access settings changed at the same moment. Nothing changed. Try again."


def status(conn: ConnectionRow) -> ConnectionStatus:
    """What a list shows for a connection: withdrawn where the operator's settings name it no
    more; else paused; else needs_key where it asks for a shared key and has none; else ready."""
    if conn.withdrawn:
        return "withdrawn"
    if conn.paused:
        return "paused"
    return "needs_key" if conn.sign_in == "key" and conn.key_ciphertext is None else "ready"


async def _connection(
    session: AsyncSession, actor: Actor, connection_id: uuid.UUID
) -> ConnectionRow | None:
    return await store.get_connection(
        session, tenant_id=actor.person.tenant_id, connection_id=connection_id
    )


MIXED_ALPHABETS: Final = (
    "A name cannot mix alphabets, as it could pass for another server's. Use one alphabet."
)


def _address_refusal(deps: Deps, name: str, key: str, url: str) -> Refused | None:
    """No connection a person adds passes for Daimon's own, or for a server the operator
    declared. The refusal is the same, so it does not say which. A name that mixes alphabets
    could pass for one, and the refusal says so."""
    if mixes_alphabets(name):
        return Refused(MIXED_ALPHABETS)
    if (
        get_mcp_server_name_rejection(key)
        or get_reserved_mcp_rejection(server_name=key, url=url, public_url=deps.public_url)
        or looks_declared(deps.identity, deps.public_url, name=name, key=key, url=url)
    ):
        return Refused("This name or address is kept for Daimon itself. Choose another.")
    return None


def new_refusal(deps: Deps, name: str, url: str) -> Refused | None:
    """Why nobody may add a server under this name at this address, asked before it is
    contacted."""
    if not name.strip():
        return Refused("Give the connection a name.")
    try:
        assert_public_https_url(url, what="address")
    except McpUrlError:
        return Refused(
            "Use the public https address of the server, such as https://example.com/mcp."
        )
    return _address_refusal(deps, name, free_key(name, ()), url)


async def create(
    session: AsyncSession,
    deps: Deps,
    person: Person,
    *,
    name: str,
    url: str,
    sign_in: SignIn,
) -> ConnectionRow | Refused:
    """Save a new connection as `person`'s, at an address already checked."""
    key = free_key(name, await taken_keys(session, person.tenant_id))
    if (refusal := _address_refusal(deps, name, key, url)) is not None:
        return refusal
    try:
        return await store.create_connection(
            session,
            tenant_id=person.tenant_id,
            key=key,
            name=name.strip(),
            url=url,
            sign_in=sign_in,
            signed_server=None,
            added_by=person.account_id,
        )
    except ConnectionTaken:
        return Refused("Another connection took this name just now. Add it again.")


async def _added_already(session: AsyncSession, person: Person, url: str) -> ConnectionRow | None:
    """The person's own connection at this address. Their adds take turns until commit, so of
    two at the same moment the second finds the first."""
    await session.execute(
        text("SELECT pg_advisory_xact_lock(hashtextextended(:key, 0))"),
        {"key": f"connection_add:{person.tenant_id}:{person.account_id}"},
    )
    rows = await store.list_connections(session, tenant_id=person.tenant_id)
    own = (c for c in rows if c.added_by == person.account_id and c.signed_server is None)
    return next((c for c in own if same_mcp_url(c.url, url)), None)


async def add(
    deps: Deps, actor: Actor, *, name: str, sign_in: SignIn, url: str, once: bool = False
) -> Outcome:
    """Add a connection that needs no sign-in, a shared key or a personal sign-in, at a public
    https address. Anyone may. A signed one is the operator's to declare (`declared`). With
    `once`, one the person has at this address already is the answer."""
    if sign_in == "signed":
        return Refused("Only whoever runs Daimon can add this kind of connection. Ask them.")
    if (missing := keys_missing(deps.fernet, sign_in)) is not None:
        return Refused(missing)
    if (refusal := new_refusal(deps, name, url)) is not None:
        return refusal
    async with deps.sessions.begin() as session:
        conn = await _added_already(session, actor.person, url) if once else None
        if conn is None:
            conn = await create(session, deps, actor.person, name=name, url=url, sign_in=sign_in)
    if isinstance(conn, Refused):
        return conn
    return Done(f"{conn.name} is added.", connection=conn)


async def may_share_widely(session: AsyncSession, actor: Actor) -> bool:
    """Whether the person may share with everyone here or a Space, which are the team's: an
    admin, or anyone on the team. A guest shares with named people only."""
    return actor.admin or await on_the_team_in(session, actor.person)


async def _audience_problem(
    session: AsyncSession,
    actor: Actor,
    audience: Audience,
    person_id: uuid.UUID | None,
    space_id: uuid.UUID | None,
) -> str | None:
    """A share names someone of this workspace: an account of it, or one of its named Spaces.
    Everyone and a Space are the team's: a guest shares with named people only."""
    tenant_id = actor.person.tenant_id
    problem = "Choose who to share with."
    if (audience == "person") != (person_id is not None) or (audience == "space") != (
        space_id is not None
    ):
        return problem
    if person_id is not None:
        account = await get_account(session, person_id)
        if account is None or account.tenant_id != tenant_id:
            return problem
    if space_id is not None:
        tenant = await get_tenant(session, tenant_id)
        if tenant is None or tenant.platform not in SPACE_MEMBERS:
            return NO_SPACE_MEMBERS
        named = (await space_ids(session, tenant_id=tenant_id)).named
        if space_id not in named.values():
            return problem
    if audience != "person" and not await may_share_widely(session, actor):
        return ONLY_THE_TEAM
    return None


async def share(
    deps: Deps,
    actor: Actor,
    connection_id: uuid.UUID,
    *,
    audience: Audience,
    person_id: uuid.UUID | None = None,
    space_id: uuid.UUID | None = None,
) -> Outcome:
    """Share a connection with one person, everyone or a Space, at once. Whoever added it may,
    and an admin. Nobody is told; each person is asked at their first use (`approval`)."""
    async with deps.sessions.begin() as session:
        return await share_in(
            session,
            actor,
            connection_id,
            audience=audience,
            person_id=person_id,
            space_id=space_id,
        )


async def share_in(
    session: AsyncSession,
    actor: Actor,
    connection_id: uuid.UUID,
    *,
    audience: Audience,
    person_id: uuid.UUID | None = None,
    space_id: uuid.UUID | None = None,
) -> Outcome:
    """`share` in the caller's transaction."""
    problem = await _audience_problem(session, actor, audience, person_id, space_id)
    if problem is not None:
        return Refused(problem)
    me = actor.person.account_id
    conn = await _connection(session, actor, connection_id)
    if conn is None:
        return Refused(GONE)
    if not manages(actor, conn):
        return Refused(NOT_YOURS)
    if audience == "person" and person_id == conn.added_by:
        return Refused(f"The person who added {conn.name} already reaches it.")
    if conn.withdrawn:
        return Refused(f"{conn.name} is not set up any more. Ask whoever runs Daimon.")
    if conn.kept_to_spaces:
        if space_id is None:
            return Refused(SPACES_ONLY)
        entry = await _space_entry(session, conn, space_id, listed=True, by=me)
        return entry if isinstance(entry, Refused) else Done("Shared.", share=entry[0])
    row = await store.add_share(
        session,
        tenant_id=conn.tenant_id,
        connection_id=conn.id,
        audience=audience,
        person_id=person_id,
        space_id=space_id,
        requested_by=me,
    )
    return Done(OUTSIDE_TOO if audience == "everyone" and conn.outside else "Shared.", share=row)


async def _space_entry(
    session: AsyncSession, conn: ConnectionRow, space_id: uuid.UUID, *, listed: bool, by: uuid.UUID
) -> tuple[ShareRow, bool] | Refused:
    """`set_space_entry`, with its refusals in words. A refusal leaves nothing written."""
    try:
        async with session.begin_nested():
            row, lost = await set_space_entry(session, conn, space_id, listed=listed, by=by)
    except (PolicyMovedOn, PolicyBusyError):
        return Refused(_BUSY)
    except AccessPolicyUnreadable as unreadable:
        return Refused(str(unreadable))
    return (row, lost) if row is not None else Refused("This Space is gone. Nothing changed.")


async def unshare(deps: Deps, actor: Actor, share_id: uuid.UUID) -> Outcome:
    """Stop sharing a connection. Applies at once. For one kept to its Spaces, the settings its
    server has for that Space go too, and the answer says so."""
    tenant_id, lost = actor.person.tenant_id, False
    async with deps.sessions.begin() as session:
        shares = await list_shares(session, tenant_id=tenant_id)
        row = next((s for s in shares if s.id == share_id), None)
        conn = (
            await _connection(session, actor, row.connection_id)
            if row is not None and row.connection_id is not None
            else None
        )
        if row is None or conn is None:
            return Refused("This share is gone. Nothing changed.")
        if not manages(actor, conn):
            return Refused(NOT_YOURS)
        if conn.kept_to_spaces:
            assert row.space_id is not None, "the entry that is its share names a Space"
            me = actor.person.account_id
            entry = await _space_entry(session, conn, row.space_id, listed=False, by=me)
            if isinstance(entry, Refused):
                return entry
            lost = entry[1]
        else:
            await store.drop_share(session, tenant_id=tenant_id, share_id=row.id)
    gone = " Its settings for this Space are now only in the operator's file." if lost else ""
    return Done(f"Not shared any more.{gone}")


async def set_preapproved(
    deps: Deps, actor: Actor, connection_id: uuid.UUID, *, preapproved: bool
) -> Outcome:
    """Let everyone who has the connection use it without being asked first, or stop. Whoever
    said yes themselves is still not asked again."""
    async with deps.sessions.begin() as session:
        conn = await _connection(session, actor, connection_id)
        if conn is None:
            return Refused(GONE)
        if (refusal := power_refusal(actor, conn)) is not None:
            return refusal
        await store.set_preapproved(
            session, tenant_id=conn.tenant_id, connection_id=conn.id, preapproved=preapproved
        )
    if preapproved:
        return Done(f"Nobody is asked before {conn.name} is used for them.")
    return Done(f"Each person is asked once before {conn.name} is used for them.")


_OUTSIDE_AUDIT: Final = "connection_outside"
_ONLY_IN_AUDIT: Final = "connection_only_in"


async def _audit(
    session: AsyncSession, actor: Actor, conn: ConnectionRow, kind: str, reason: str, *, ok: bool
) -> None:
    person = actor.person
    await append_event(
        session,
        tenant_id=conn.tenant_id,
        account_id=person.account_id,
        agent_id=None,
        platform=person.platform,
        platform_user_id=person.platform_user_id,
        tool_name=kind,
        operation=kind,
        outcome="allowed" if ok else "denied",
        reason=reason,
        scope=f"connection:{conn.id}",
    )


async def set_outside(
    deps: Deps, actor: Actor, connection_id: uuid.UUID, *, outside: bool
) -> Outcome:
    """Let the connection be used where people from outside the team read, or stop. Those who
    have it use it there; people from outside only where everyone here has it. Each try is
    audited."""
    async with deps.sessions.begin() as session:
        conn = await _connection(session, actor, connection_id)
        if conn is None:
            return Refused(GONE)
        refusal = power_refusal(actor, conn)
        if refusal is None and conn.kept_to_spaces:
            refusal = Refused(SPACES_ONLY)
        everyone = False
        if refusal is None:
            await store.set_outside(
                session, tenant_id=conn.tenant_id, connection_id=conn.id, outside=outside
            )
            everyone = any(s.audience == "everyone" for s in await shares_of(session, conn))
            conn = await _connection(session, actor, connection_id) or conn
        reason = "not_allowed" if refusal else "on" if outside else "off"
        await _audit(session, actor, conn, _OUTSIDE_AUDIT, reason, ok=refusal is None)
    if refusal is not None:
        return refusal
    if not outside:
        return Done(f"{conn.name} is closed to people from outside.", connection=conn)
    return Done(
        f"{conn.name} can be used where people from outside read."
        + (" It is shared with everyone here, so they can use it too." if everyone else ""),
        connection=conn,
    )


MOST_CHANNELS: Final = 100
ANYWHERE: Final = "It works in every channel again."


async def set_only_in(
    deps: Deps, actor: Actor, connection_id: uuid.UUID, *, channels: Collection[str] | None
) -> Outcome:
    """Keep the connection to these channels and their threads, or with None let it work
    anywhere again. Taking off the last channel leaves it in none: only None widens it. Private
    chats, the web app and coding tools are no channels, so this changes nothing there. Each try
    is audited."""
    async with deps.sessions.begin() as session:
        conn = await _connection(session, actor, connection_id)
        if conn is None:
            return Refused(GONE)
        tenant = await get_tenant(session, conn.tenant_id)
        platform = "" if tenant is None else tenant.platform
        kept: list[str] = []
        refusal = power_refusal(actor, conn)
        if refusal is None and len(set(channels or ())) > MOST_CHANNELS:
            refusal = Refused(f"A connection can be kept to at most {MOST_CHANNELS} channels.")
        if refusal is None:
            try:
                kept = [normalize_channel_id(platform, each) for each in channels or ()]
            except InvalidChannelId:
                refusal = Refused("That is not a channel id. Name the channels by their ids.")
        if refusal is None:
            await store.set_only_in(
                session,
                tenant_id=conn.tenant_id,
                connection_id=conn.id,
                channels=None if channels is None else kept,
            )
        reason = "not_allowed" if refusal else "anywhere" if channels is None else "kept"
        await _audit(session, actor, conn, _ONLY_IN_AUDIT, reason, ok=refusal is None)
    if refusal is not None:
        return refusal
    if channels is None:
        return Done(ANYWHERE)
    if not kept:
        return Done(f"{conn.name} works in no channel now. Name channels to let it work again.")
    return Done(f"{conn.name} works only in the channels you named.")


_NOT_LISTED: Final = "This connection does not list that tool. Check its tools again."


async def set_tools(
    deps: Deps,
    actor: Actor,
    connection_id: uuid.UUID,
    levels: Mapping[str, Level],
    *,
    listed: Sequence[Listed] = (),
) -> Outcome:
    """Whoever has an admin's power over the connection says what tools may do, by name: all of
    them, or nothing where one is refused. It holds for the name, whatever its server says of the
    tool later. Nobody else changes a level, not even to tighten it. `listed` is what a server that
    lists tools per person (`lists_per_person`) lists for them, the only tools they can name."""
    async with deps.sessions.begin() as session:
        conn = await _connection(session, actor, connection_id)
        if conn is None:
            return Refused(GONE)
        if (refusal := power_refusal(actor, conn)) is not None:
            return refusal
        if (refusal := await tools_refusal(session, deps.identity, conn, levels)) is not None:
            return refusal
        if lists_per_person(conn):
            found = [note for note in kept_notes(conn, listed) if note.name in levels]
            if levels.keys() - {note.name for note in found}:
                return Refused(_NOT_LISTED)
            await store.note_tools(
                session, tenant_id=conn.tenant_id, connection_id=conn.id, listed=found
            )
        for name, level in levels.items():
            await store.set_level(
                session, tenant_id=conn.tenant_id, connection_id=conn.id, name=name, level=level
            )
    return Done("Saved.")


async def tools_refusal(
    session: AsyncSession,
    identity: McpIdentitySettings,
    conn: ConnectionRow,
    levels: Mapping[str, Level],
) -> Refused | None:
    """Why these tools cannot have these levels, for the change and the card that asks for it.
    Whether a server that lists tools per person lists them is for the change alone to say: the
    card is made where the server cannot be asked."""
    if not levels:
        return Refused("Name the tools with the level each gets.")
    if levels.get(INSTRUCTIONS) == "ask":
        return Refused(f"{INSTRUCTIONS} run nothing. Give them full access or no access.")
    if lists_per_person(conn):
        return None
    rows = await store.list_tools(session, tenant_id=conn.tenant_id, connection_id=conn.id)
    wanted = [r.model_copy(update={"level": levels[r.name]}) for r in rows if r.name in levels]
    if levels.keys() - {row.name for row in wanted}:
        return Refused(_NOT_LISTED)
    capped = within(identity, conn, wanted)
    if over := [a.name for a, b in zip(wanted, capped, strict=True) if a.level != b.level]:
        always = "always ask" if len(over) > 1 else "always asks"
        return Refused(
            f"{', '.join(sorted(over))} {always} a person first. Choose ask first or no access."
        )
    return None


async def pause(deps: Deps, actor: Actor, connection_id: uuid.UUID) -> Outcome:
    """Stop all use of a connection, by agents too. The adder or an admin; applies at once."""
    return await _set_paused(deps, actor, connection_id, paused=True)


async def resume(deps: Deps, actor: Actor, connection_id: uuid.UUID) -> Outcome:
    """Turn a paused connection back on: an admin, or whoever paused it."""
    return await _set_paused(deps, actor, connection_id, paused=False)


async def _set_paused(
    deps: Deps, actor: Actor, connection_id: uuid.UUID, *, paused: bool
) -> Outcome:
    async with deps.sessions.begin() as session:
        conn = await _connection(session, actor, connection_id)
        if conn is None:
            return Refused(GONE)
        if not manages(actor, conn):
            return Refused(NOT_YOURS)
        held = conn.paused and not may_resume(actor, conn)
        if held and not paused:
            return Refused(ADMIN_PAUSED)
        if not held:  # pausing it again would make another's pause theirs to end
            await store.set_paused(
                session,
                tenant_id=conn.tenant_id,
                connection_id=conn.id,
                paused=paused,
                by=actor.person.account_id,
            )
    return Done(f"{conn.name} is {'paused' if paused else 'on again'}.")


def remove_refusal(actor: Actor, conn: ConnectionRow) -> Refused | None:
    """Why this person may not remove the connection. One the operator's settings name would
    come back, so it is theirs to take away first. One that lists tools per person stays for good:
    only its row says that its records and rules may not name a tool (`calls.tool_names`)."""
    if not manages(actor, conn):
        return Refused(NOT_YOURS)
    if conn.signed_server is not None and not conn.withdrawn:
        return Refused(
            f"{conn.name} is set up by whoever runs Daimon. Ask them to take it away, or pause it."
        )
    if lists_per_person(conn):
        return Refused(
            f"{conn.name} stays here, turned off, so that its record keeps private which tools "
            "were shown to whom."
        )
    return None


async def remove(deps: Deps, actor: Actor, connection_id: uuid.UUID) -> Outcome:
    """Remove a connection and delete people's sign-ins to it."""
    async with deps.sessions.begin() as session:
        conn = await _connection(session, actor, connection_id)
        if conn is None:
            return Refused(GONE)
        if (refusal := remove_refusal(actor, conn)) is not None:
            return refusal
        await delete_connector_tokens_for_agent(session, agent_id=conn.id)
        await store.delete_connection(session, tenant_id=conn.tenant_id, connection_id=conn.id)
    return Done(f"{conn.name} is removed.")


async def share_agent(
    deps: Deps,
    actor: Actor,
    agent: BetaManagedAgentsAgent,
    *,
    audience: Audience,
    person_id: uuid.UUID | None = None,
    space_id: uuid.UUID | None = None,
) -> Outcome:
    """Share a Daimon agent so a person can use it from their coding tool, at once.
    The caller has checked the actor may edit the agent."""
    async with deps.sessions() as session:
        problem = await agent_share_refusal(
            session, actor.person.tenant_id, agent
        ) or await _audience_problem(session, actor, audience, person_id, space_id)
    if problem is not None:
        return Refused(problem)
    me = actor.person.account_id
    if actor.admin and person_id == me:
        return Refused("You already see every agent from your coding tool.")
    async with deps.sessions.begin() as session:
        row = await store.add_share(
            session,
            tenant_id=actor.person.tenant_id,
            agent_id=derive_agent_uuid(tenant_id=actor.person.tenant_id, ma_agent_id=agent.id),
            audience=audience,
            person_id=person_id,
            space_id=space_id,
            requested_by=me,
        )
    return Done("Shared.", share=row)


async def unshare_agent(
    deps: Deps, actor: Actor, agent: BetaManagedAgentsAgent, share_id: uuid.UUID
) -> Outcome:
    """Stop sharing an agent. Applies at once."""
    tenant_id = actor.person.tenant_id
    async with deps.sessions.begin() as session:
        row = await store.get_share(session, tenant_id=tenant_id, share_id=share_id)
        if row is None or row.agent_id != derive_agent_uuid(
            tenant_id=tenant_id, ma_agent_id=agent.id
        ):
            return Refused("This share is gone. Nothing changed.")
        await store.drop_share(session, tenant_id=tenant_id, share_id=row.id)
    return Done("Not shared any more.")


async def go_on(session: AsyncSession, form: CredentialRequestRow, now: datetime) -> None:
    """The work a request card holds goes on in its conversation, as the person who pressed it.
    The wake poller starts it: the press may be answered in another process."""
    await record_input_continuation(
        session, form, platform=cast('ChatPlatform | Literal["web"]', form.platform),
        available_at=now,
    )  # fmt: skip


async def forget_left(
    session: AsyncSession, *, tenant_id: uuid.UUID, platform: str, user_ids: Collection[str]
) -> None:
    """People who left a workspace lose the shares made to them there and what they said
    yes to, as erasure does in every workspace."""
    principals = await list_principals_by_external_ids(
        session, tenant_id=tenant_id, external_ids=user_ids
    )
    await _forget(session, tenant_id, {p.account_id for p in principals if p.platform == platform})


async def forget_absent(
    session: AsyncSession, *, tenant_id: uuid.UUID, platform: str, present: Collection[str]
) -> None:
    """After a full member list: whoever holds a share or a yes here and is not in
    `present` left."""
    held = {s.person_id for s in await store.list_shares(session, tenant_id=tenant_id)}
    held |= await connection_consents.list_people(session, tenant_id=tenant_id)
    held |= await connection_approvals.list_people(session, tenant_id=tenant_id)
    users = await platform_external_ids(
        session, tenant_id=tenant_id, platform=platform, account_ids={a for a in held if a}
    )
    await _forget(session, tenant_id, {a for a, user in users.items() if user not in present})


async def _forget(session: AsyncSession, tenant_id: uuid.UUID, account_ids: set[uuid.UUID]) -> None:
    for account_id in account_ids:
        await store.delete_shares_for_account(session, account_id=account_id, tenant_id=tenant_id)
        for yeses in (connection_approvals, connection_consents):
            await yeses.delete_for_account(session, account_id=account_id, tenant_id=tenant_id)
