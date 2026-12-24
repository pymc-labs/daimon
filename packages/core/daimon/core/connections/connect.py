"""One request card connects a server and gives it to the agent: what the card says, and every
rule of its press.

`propose` runs in the tool call: it contacts the server and works out the card. `press` runs
when its person answers, in whichever adapter drew it, and says what to do next (`Step`). A
press does what the card showed, no more: the person's standing and the agent are read again,
only the tool wordings the card named are approved, and all it writes is one transaction. A
sign-in in the browser ends the same way in `signed_in`.

An adapter draws the card (`posted_controls.card_for_request`), and on a press opens the key
form where `wants_key`, else answers the chat app first and then calls `press`. It never decides
anything.
"""

from __future__ import annotations

import uuid
from collections.abc import Sequence
from dataclasses import dataclass
from typing import Final, Literal

import httpx
import structlog
from anthropic.types.beta import BetaManagedAgentsAgent
from daimon.core.agent_editing import system_agent_rejection
from daimon.core.agent_ownership import owns_agent
from daimon.core.agent_pins import FormPinRefused, consume_form_unless_pinned, request_pin_refusal
from daimon.core.connections import agents, calls, keys, look, requests, review, sign_in
from daimon.core.connections.access import reachable
from daimon.core.connections.calls import CallDeps
from daimon.core.connections.connect_card import (
    CONNECT_KINDS,
    Result,
    Shown,
    Standing,
    plain,
    shown_of,
    shown_tools,
)
from daimon.core.connections.model import (
    Actor,
    Outcome,
    Person,
    Refused,
    keys_missing,
    manages,
    shown_host,
)
from daimon.core.connections.review import Listed
from daimon.core.connections.upstream import NeedsSignIn, plan_upstream
from daimon.core.constants import MAX_SECRET_VALUE_BYTES
from daimon.core.defaults.ma_index import find_agent_by_derived_uuid
from daimon.core.github_credentials import encrypt_token
from daimon.core.mcp_oauth import begin_mcp_oauth_flow, start_url
from daimon.core.mcp_server_url import same_mcp_url
from daimon.core.mcp_tool_call import McpCallError
from daimon.core.posted_controls.cards import (
    ALREADY_USED_MESSAGE,
    NO_LONGER_VALID_MESSAGE,
    WRONG_REQUESTER_MESSAGE,
    CardState,
    PostedCard,
    card_for_request,
    expired_message,
)
from daimon.core.stores import connection_consents
from daimon.core.stores import connections as store
from daimon.core.stores import credential_requests as forms
from daimon.core.stores.connection_consents import ConsentKey
from daimon.core.stores.connections import AgentNameTaken, ConnectionRow, ToolNote
from daimon.core.stores.domain import CredentialRequestRow, McpOAuthFlowRow
from daimon.core.workflows.publish_asks import names_of
from sqlalchemy.ext.asyncio import AsyncSession

log = structlog.get_logger(__name__)

ELSEWHERE: Final = "This server is already added to Daimon. Ask an admin to share it with you."
_AGENT_GONE: Final = "This agent is gone. Ask an admin which agent to use."
_ASK_AGAIN: Final = "Ask Daimon to connect it again."
_CHANGED: Final = f"What you may do changed since this card was made. {_ASK_AGAIN}"
_ADDED: Final = f"This server was added while the card was open. {_ASK_AGAIN}"
_SETTLED: Final[dict[str | None, CardState]] = {
    None: "received",
    "applied": "applied",
    "replaced_by_newer": "replaced",
    "expired": "expired",
    "expired_card_pending": "expired",
    "expired_card_updated": "expired",
}
_RANK: Final[dict[Standing, int]] = {"member": 0, "owner": 1, "admin": 2}


@dataclass(frozen=True, slots=True)
class Proposed:
    """A card to post: the server's name and address, the connection it is where one exists, and
    what the card shows."""

    name: str
    url: str
    connection_id: uuid.UUID | None
    shown: Shown


@dataclass(frozen=True, slots=True)
class Step:
    """What an adapter does after a press.

    `form`: open the key form, and press again with the key. `link`: show `link` to the presser
    alone; the rest follows their sign-in. `done`: the card says the rest. `refused`: tell the
    presser `text`. Where `row` is set the card is drawn again from it in `state`; else it stays
    as it is and can be pressed again."""

    kind: Literal["form", "link", "done", "refused"]
    text: str = ""
    link: str | None = None
    row: CredentialRequestRow | None = None
    state: CardState = "applied"


class _Stop(Exception):
    """Undo the press; the person reads why. `settle` ends the card too."""

    def __init__(self, text: str, *, settle: bool = True) -> None:
        super().__init__(text)
        self.text = text
        self.settle = settle


# What the card says


async def _standing(
    session: AsyncSession, actor: Actor, agent: BetaManagedAgentsAgent, conn: ConnectionRow | None
) -> Standing:
    """What the asker may do now: a connection someone else added is theirs to ask for only."""
    if actor.admin:
        return "admin"
    person = actor.person
    own = (conn is None or manages(actor, conn)) and system_agent_rejection(agent) is None
    if own and await owns_agent(
        session,
        tenant_id=person.tenant_id,
        ma_agent_id=str(agent.id),
        account_id=person.account_id,
    ):
        return "owner"
    return "member"


async def _known(deps: CallDeps, actor: Actor, url: str) -> tuple[bool, ConnectionRow | None, bool]:
    """Whether the address is added already, the connection the asker may use, and whether they
    manage it."""
    person, sessions = actor.person, deps.upstream.sessions
    async with sessions() as session:
        rows = await store.list_connections(session, tenant_id=person.tenant_id)
    same = [c for c in rows if c.signed_server is None and same_mcp_url(c.url, url)]
    if not same:
        return False, None, False
    if mine := next((c for c in same if manages(actor, c)), None):
        return True, mine, True
    reached = {
        r.connection.id for r in await reachable(sessions, person, now=deps.upstream.clock())
    }
    return True, next((c for c in same if c.id in reached), None), False


async def propose(
    deps: CallDeps,
    actor: Actor,
    agent: BetaManagedAgentsAgent,
    *,
    url: str,
    name: str | None,
    conversation: str | None,
) -> Proposed | Refused:
    """The card that connects the server at `url` and gives it to `agent`. `conversation` is the
    private chat the asker is in, None in a room. The server is contacted once every rule that
    needs no answer from it has passed."""
    if (refusal := agents.no_connections(agent)) is not None:
        return refusal
    wanted = plain(name or "") or look.name_for(url)
    if (refusal := requests.new_refusal(deps.changes, wanted, url)) is not None:
        return refusal
    added, conn, managed = await _known(deps, actor, url)
    if conn is not None:
        return await _propose_known(deps, actor, agent, conn, managed, conversation)
    if added:
        return Refused(ELSEWHERE)
    async with deps.upstream.sessions() as session:
        standing = await _standing(session, actor, agent, None)
    if (refusal := await _channel_refusal(deps, actor, agent, standing)) is not None:
        return refusal
    found = await look.look(deps, url)
    if isinstance(found, Refused):
        return found
    if (missing := keys_missing(deps.upstream.fernet, found.sign_in)) is not None:
        return Refused(missing)
    if found.sign_in == "person" and deps.app_root_url is None:
        return Refused(calls.SIGN_IN_NOT_SET_UP)
    tools, count = shown_tools(review.tool_notes(found.listed))
    return Proposed(
        wanted,
        url,
        None,
        Shown(
            sign_in=found.sign_in,
            standing=standing,
            address=url,
            needs={"key": "key", "person": "sign_in"}.get(found.sign_in),  # pyright: ignore[reportArgumentType]
            tools=tools,
            count=count,
            conversation=conversation if standing == "member" else None,
        ),
    )


async def add_alone(deps: CallDeps, actor: Actor, *, url: str, name: str | None) -> Outcome:
    """Add the server at `url` for the person alone, from their coding tool: no agent asks and
    there is no card."""
    wanted = plain(name or "") or look.name_for(url)
    if (refusal := requests.new_refusal(deps.changes, wanted, url)) is not None:
        return refusal
    found = await look.look(deps, url)
    if isinstance(found, Refused):
        return found
    return await requests.add(deps.changes, actor, name=wanted, url=url, sign_in=found.sign_in)


async def _channel_refusal(
    deps: CallDeps, actor: Actor, agent: BetaManagedAgentsAgent, standing: Standing
) -> Refused | None:
    """Admins decide a request from anywhere, so none is made for a channel's own agent."""
    if standing != "member":
        return None
    return await requests.channel_agent_refusal(deps.changes, actor.person.tenant_id, agent)


async def _needs(
    deps: CallDeps, person: Person, conn: ConnectionRow
) -> Literal["key", "sign_in"] | None:
    if conn.sign_in == "key":
        return "key" if conn.key_ciphertext is None else None
    if conn.sign_in != "person":
        return None
    plan = await plan_upstream(deps.upstream, person, conn)
    return "sign_in" if isinstance(plan, NeedsSignIn) else None


async def _waiting(session: AsyncSession, conn: ConnectionRow) -> list[ToolNote]:
    rows = await store.list_tools(session, tenant_id=conn.tenant_id, connection_id=conn.id)
    return [
        ToolNote(r.name, r.digest, r.kind or r.suggested, {}) for r in rows if r.state == "waiting"
    ]


async def _account(session: AsyncSession, person: Person, conn: ConnectionRow) -> str | None:
    """Whose account a signed connection uses, for the card."""
    if conn.sign_in != "signed":
        return None
    (name,) = await names_of(session, person.tenant_id, [person.account_id])
    return plain(name)


async def _propose_known(
    deps: CallDeps,
    actor: Actor,
    agent: BetaManagedAgentsAgent,
    conn: ConnectionRow,
    managed: bool,
    conversation: str | None,
) -> Proposed | Refused:
    """The card that gives a connection the asker already uses."""
    person = actor.person
    needs = await _needs(deps, person, conn)
    # A key its adder has yet to enter is asked for on the card.
    ready = conn if needs != "key" or not managed else _with_key(conn)
    if (refusal := agents.giving_refusal(deps.changes, ready, agent)) is not None:
        return refusal
    async with deps.upstream.sessions() as session:
        held = await _agent_holds(session, conn, str(agent.id))
        standing = await _standing(session, actor, agent, conn)
        waiting = await _waiting(session, conn)
        account = await _account(session, person, conn)
    if held:
        return Refused(
            f"{agent.name} already has {conn.name}. Use it, and call sign_in_to_connection "
            "first where it asks for the person's sign-in."
        )
    if (refusal := await _channel_refusal(deps, actor, agent, standing)) is not None:
        return refusal
    if needs == "sign_in" and deps.app_root_url is None:
        return Refused(calls.SIGN_IN_NOT_SET_UP)
    tools, count = shown_tools(waiting)
    return Proposed(
        conn.name,
        conn.url,
        conn.id,
        Shown(
            sign_in=conn.sign_in,
            standing=standing,
            address=shown_host(conn),
            needs=needs,
            ready=conn.reviewed and not waiting,
            tools=tools,
            count=count,
            account=account,
            conversation=conversation if standing == "member" else None,
        ),
    )


def _with_key(conn: ConnectionRow) -> ConnectionRow:
    """The connection as it is once the card's key is saved, to check everything else."""
    return conn.model_copy(update={"key_ciphertext": b"-"})


def key_card(conn: ConnectionRow) -> Shown:
    """The card that asks for a new shared key and gives nothing to an agent."""
    return Shown(
        sign_in="key", standing="member", address=shown_host(conn), needs="key", gives=False
    )


async def _agent_holds(session: AsyncSession, conn: ConnectionRow, agent_id: str | None) -> bool:
    held = await store.agent_connections(session, tenant_id=conn.tenant_id, agent_id=agent_id or "")
    return conn.id in {given.id for given, _ in held}


async def _own_account_refusal(
    deps: CallDeps, actor: Actor, conn: ConnectionRow, agent_id: str | None
) -> Refused | None:
    """Why the asker has no account of their own to use here. A signed connection has no
    sign-in page, so there is something to agree to only where the agent was given it."""
    if conn.sign_in == "signed":
        async with deps.upstream.sessions() as session:
            if await _agent_holds(session, conn, agent_id):
                return None
    refusal = await calls.sign_in_refusal(deps, actor, conn.id, agent_id=agent_id)
    return None if refusal is None else Refused(refusal.text)


async def sign_in_card(
    deps: CallDeps, actor: Actor, conn: ConnectionRow, agent_id: str | None
) -> Shown | Refused:
    """The card for a person's own account on a connection that is there."""
    if (refusal := await _own_account_refusal(deps, actor, conn, agent_id)) is not None:
        return refusal
    needs = await _needs(deps, actor.person, conn)
    async with deps.upstream.sessions() as session:
        account = await _account(session, actor.person, conn)
    return Shown(
        sign_in=conn.sign_in,
        standing="member",
        address=shown_host(conn),
        needs=needs,
        account=account,
    )


async def opened(
    deps: CallDeps, actor: Actor, request_id: uuid.UUID
) -> tuple[CredentialRequestRow, PostedCard] | None:
    """The person's own request and its card as it stands now, for a page that shows it where a
    chat shows no card. `request_id` is the one in its link."""
    async with deps.upstream.sessions() as session:
        row = await forms.get_credential_request_by_idempotency_key(
            session, idempotency_key=request_id
        )
    if (
        row is None
        or row.kind not in CONNECT_KINDS
        or row.tenant_id != actor.person.tenant_id
        or row.account_id != actor.person.account_id
    ):
        return None
    if row.used_at is None:
        state = "expired" if row.expires_at <= deps.upstream.clock() else "requested"
    else:
        state = _SETTLED.get(row.outcome, "refused")
    declined = "sign_in_declined" if row.outcome == "declined" else None
    return row, card_for_request(row, state=state, refusal=declined)


# The press


def wants_key(row: CredentialRequestRow) -> bool:
    """Whether a press on this card opens the key form. Pure, so an adapter can open it in the
    moment it has."""
    shown = shown_of(row)
    return row.kind == "connect" and shown is not None and shown.needs == "key"


async def press(
    deps: CallDeps,
    actor: Actor,
    token: str,
    *,
    key: str | None = None,
    located: bool = False,
) -> Step:
    """Answer one press on a connection's card, as `actor` (who pressed, their admin standing
    read now). `key` is what they typed into the form. `located`: the adapter checked that the
    press came from the card's own conversation. It may contact the server, so the adapter
    answers the chat app first."""
    now = deps.upstream.clock()
    async with deps.upstream.sessions() as session:
        row = await forms.peek_credential_request(session, token=token)
    if row is None or row.kind not in CONNECT_KINDS or row.tenant_id != actor.person.tenant_id:
        return Step("refused", NO_LONGER_VALID_MESSAGE)
    if row.account_id != actor.person.account_id:
        return Step("refused", WRONG_REQUESTER_MESSAGE)
    if row.used_at is not None:
        return Step("refused", ALREADY_USED_MESSAGE)
    if row.expires_at <= now:
        return Step("refused", _expired(row))
    if wants_key(row) and key is None:
        return Step("form")
    try:
        return await _answer(deps, actor, row, key=key, located=located)
    except _Stop as stop:
        if not stop.settle:
            return Step("refused", stop.text)
        return await _end(deps, row, stop.text)
    except FormPinRefused as err:
        return await _end(deps, row, err.refusal)
    except AgentNameTaken:  # another giving took the free name in this moment
        return Step("refused", "The agent was just given another connection. Press again.")


def _expired(row: CredentialRequestRow) -> str:
    return expired_message(
        kind="connect" if row.kind == "connect" else "connection_sign_in",
        agent_name=row.target_name or "the agent",
        responder_name=row.responder_name or "Daimon",
        target=row.target,
    )


async def _end(deps: CallDeps, row: CredentialRequestRow, text: str) -> Step:
    """Nothing was done and the card is over. Nothing goes on: the person asks again."""
    async with deps.upstream.sessions.begin() as session:
        await forms.consume_credential_request(session, token=row.token, now=deps.upstream.clock())
        await forms.set_credential_request_outcome(
            session, token=row.token, outcome="policy_refused"
        )
    return Step("refused", text, row=row, state="refused")


async def _agent_of(deps: CallDeps, row: CredentialRequestRow) -> BetaManagedAgentsAgent:
    agent = await find_agent_by_derived_uuid(
        deps.changes.client,
        tenant_id=row.tenant_id,
        agent_id=row.agent_id,
        records=deps.upstream.sessions,
    )
    if agent is None:
        raise _Stop(_AGENT_GONE)
    return agent


async def _answer(
    deps: CallDeps, actor: Actor, row: CredentialRequestRow, *, key: str | None, located: bool
) -> Step:
    shown = shown_of(row)
    assert shown is not None, "a connection's card is posted with what it shows"
    person, sessions, now = actor.person, deps.upstream.sessions, deps.upstream.clock()
    agent = await _agent_of(deps, row)
    conn = await _still(deps, actor, row, shown)
    if row.kind == "connect" and shown.gives:
        async with sessions() as session:
            standing = await _standing(session, actor, agent, conn)
        if _RANK[standing] < _RANK[shown.standing]:
            raise _Stop(_CHANGED)
        checked = None if conn is None else _with_key(conn) if key is not None else conn
        refusal = (
            agents.no_connections(agent)
            if checked is None
            else agents.giving_refusal(deps.changes, checked, agent)
        ) or await _channel_refusal(deps, actor, agent, shown.standing)
        if refusal is not None:
            raise _Stop(refusal.text)
    if (missing := keys_missing(deps.upstream.fernet, shown.sign_in)) is not None:
        raise _Stop(missing)
    listed = await _heard(deps, row, conn, shown, key)
    signs_in = shown.sign_in == "person" and (
        conn is None or await _needs(deps, person, conn) == "sign_in"
    )
    if signs_in and deps.app_root_url is None:
        raise _Stop(calls.SIGN_IN_NOT_SET_UP)
    changes_agent = row.kind == "connect" and shown.gives and shown.standing != "member"
    async with sessions.begin() as session:
        spent = (
            await consume_form_unless_pinned(
                session, row=row, agent=agent, now=now, location_verified=located
            )
            if changes_agent
            else await forms.consume_credential_request(session, token=row.token, now=now)
        )
        if spent is None:
            raise _Stop(ALREADY_USED_MESSAGE, settle=False)
        if conn is None:
            made = await requests.create(
                session,
                deps.changes,
                person,
                name=row.target,
                url=row.mcp_server_url or "",
                sign_in=shown.sign_in,
                changes="ask",
            )
            if isinstance(made, Refused):
                raise _Stop(made.text)
            conn = made
        if key is not None:
            assert deps.upstream.fernet is not None, "refused above"
            await store.set_key(
                session,
                tenant_id=conn.tenant_id,
                connection_id=conn.id,
                ciphertext=encrypt_token(deps.upstream.fernet, key.strip()),
            )
        if signs_in:
            assert deps.app_root_url is not None, "refused above"
            row = await forms.record_press(
                session,
                token=row.token,
                connection_id=conn.id,
                shown=shown.model_dump(mode="json"),
                mcp_server_url=conn.url,
            )
            flow = await begin_mcp_oauth_flow(
                session, request=row, app_root_url=deps.app_root_url, now=now
            )
            link = start_url(deps.app_root_url, state=flow.state)
            return Step("link", link=link, row=row, state="received")
        row = await _finish(session, deps, person, row, shown, conn, listed)
    log.info("connections.connect.pressed", kind=row.kind, connection_id=str(conn.id))
    return Step("done", row=row)


async def _still(
    deps: CallDeps, actor: Actor, row: CredentialRequestRow, shown: Shown
) -> ConnectionRow | None:
    """The connection the card is for, as it is now: None for a new one."""
    if row.connection_id is None:
        added, _, _ = await _known(deps, actor, row.mcp_server_url or "")
        if added:
            raise _Stop(_ADDED)
        return None
    async with deps.upstream.sessions() as session:
        conn = await store.get_connection(
            session, tenant_id=row.tenant_id, connection_id=row.connection_id
        )
    if conn is None or conn.sign_in != shown.sign_in:
        raise _Stop(agents.GONE)
    if row.kind == "connection_sign_in":
        refusal = await _own_account_refusal(deps, actor, conn, row.target_ma_agent_id)
        if refusal is not None:
            raise _Stop(refusal.text)
        return conn
    if shown.needs == "key":
        if (refusal := keys.key_refusal(deps.changes, actor, conn)) is not None:
            raise _Stop(refusal.text)
    elif not manages(actor, conn) and conn.id not in {
        r.connection.id
        for r in await reachable(deps.upstream.sessions, actor.person, now=deps.upstream.clock())
    }:
        raise _Stop(agents.GONE)
    return conn


async def _heard(
    deps: CallDeps,
    row: CredentialRequestRow,
    conn: ConnectionRow | None,
    shown: Shown,
    key: str | None,
) -> tuple[Listed, ...]:
    """What the server lists at the press, for the key just entered or a new server that wants
    none. A server that is down or slow holds nothing up: its tools are read later."""
    if key is not None:
        if not key.strip():
            raise _Stop("The key cannot be empty. Try again.", settle=False)
        if len(key.strip().encode()) > MAX_SECRET_VALUE_BYTES:
            raise _Stop(
                f"That key is too long. The most is {MAX_SECRET_VALUE_BYTES} bytes.", settle=False
            )
    elif conn is not None or shown.sign_in != "none":
        return ()
    url = (conn.url if conn is not None else row.mcp_server_url) or ""
    try:
        return await look.listing(deps.upstream, url, None if key is None else key.strip())
    except McpCallError as err:
        if err.kind == "refused" and err.status in (401, 403):
            if key is not None:
                raise _Stop(
                    f"{plain(row.target)} did not accept this key. Press the button to try again.",
                    settle=False,
                ) from None
            raise _Stop(f"{plain(row.target)} asks for a sign-in now. {_ASK_AGAIN}") from None
        log.info("connections.connect.not_listed", failure=err.kind)
        return ()


async def _finish(
    session: AsyncSession,
    deps: CallDeps,
    person: Person,
    row: CredentialRequestRow,
    shown: Shown,
    conn: ConnectionRow,
    listed: Sequence[Listed],
) -> CredentialRequestRow:
    """All that follows once the server lets the person in, in the caller's transaction."""
    now, agent_id = deps.upstream.clock(), row.target_ma_agent_id or ""
    result: Result | None = None
    if row.kind == "connection_sign_in":
        if await _agent_holds(session, conn, agent_id):
            await requests.say_yes(session, conn, agent_id, person.account_id)
    elif not shown.gives:
        await review.note_listing(session, conn, listed)
        result = "key_saved"
    else:
        await store.note_tools(
            session,
            tenant_id=conn.tenant_id,
            connection_id=conn.id,
            listed=review.tool_notes(listed),
        )
        result = await _give(session, deps, person, row, shown, conn)
    row = await forms.record_press(
        session,
        token=row.token,
        connection_id=conn.id,
        shown=shown.model_copy(update={"result": result}).model_dump(mode="json"),
        mcp_server_url=row.mcp_server_url,
        outcome="applied",
    )
    if result != "admin_gives" or shown.conversation is not None:
        await requests.go_on(session, row, now)
    return row


async def _give(
    session: AsyncSession,
    deps: CallDeps,
    person: Person,
    row: CredentialRequestRow,
    shown: Shown,
    conn: ConnectionRow,
) -> Result:
    """Give the connection to the agent as the card said, or ask an admin to. Whatever waits
    for an admin is one request."""
    now, agent_id = deps.upstream.clock(), row.target_ma_agent_id or ""
    if shown.standing == "member":
        await requests.ask_to_give(
            session,
            Actor(person, admin=False),
            conn,
            agent_id=agent_id,
            agent_name=row.target_name or "The agent",
            form_id=row.token,
        )
        if shown.conversation is not None:
            await connection_consents.allow(
                session,
                ConsentKey(
                    conn.tenant_id,
                    person.account_id,
                    agent_id,
                    row.platform or person.platform,
                    shown.conversation,
                ),
            )
        return "admin_gives"
    await agents.add_to_agent(session, conn, agent_id, by=person.account_id)
    await requests.say_yes(session, conn, agent_id, person.account_id)
    approved = conn.reviewed
    if shown.approves:
        named = {tool.digest for tool in shown.tools}
        for tool in await store.list_tools(
            session, tenant_id=conn.tenant_id, connection_id=conn.id
        ):
            if tool.state == "waiting" and tool.digest in named:
                await requests.approve_wording(session, conn, tool, person.account_id, now)
                approved = True
    admin = shown.standing == "admin"
    asked = await review.ask_admins(session, conn, form_id=row.token if admin else None)
    if approved and not asked:
        return "everyone"
    return "approve_next" if admin else "admin_asked"


# After the browser


async def signed_in(
    deps: CallDeps,
    http: httpx.AsyncClient,
    *,
    flow: McpOAuthFlowRow,
    row: CredentialRequestRow,
    code: str,
    configured_client: bool,
) -> Step:
    """The person came back from the server's own sign-in: their grant is stored and the press
    is finished, in one transaction. The press checked who they are minutes ago; the agent is
    looked up again. Raises what `sign_in.complete` raises."""
    shown = shown_of(row)
    assert shown is not None and deps.upstream.fernet is not None, "the press checked both"
    settled: list[CredentialRequestRow] = []
    try:
        agent = await _agent_of(deps, row)

        async def prepare(token: str) -> sign_in.Work:
            try:
                listed = await look.listing(deps.upstream, flow.mcp_server_url, token)
            except McpCallError as err:
                log.info("connections.connect.not_listed", failure=err.kind)
                listed = ()

            async def finish(session: AsyncSession, conn: ConnectionRow) -> None:
                if row.kind == "connect" and shown.standing != "member":
                    # The press proved the place; nothing the browser sends could.
                    refusal = await request_pin_refusal(
                        session, row=row, agent=agent, location_verified=True
                    )
                    if refusal is not None:
                        raise _Stop(refusal)
                person = Person(
                    row.tenant_id,
                    row.account_id,
                    row.platform or "",
                    row.requester_platform_user_id,
                )
                settled.append(await _finish(session, deps, person, row, shown, conn, listed))

            return finish

        await sign_in.complete(
            http,
            flow=flow,
            code=code,
            fernet=deps.upstream.fernet,
            now=deps.upstream.clock(),
            session_factory=deps.upstream.sessions,
            configured_client=configured_client,
            prepare=prepare,
        )
    except _Stop as stop:
        return await _end(deps, row, stop.text)
    except AgentNameTaken:
        return await _end(deps, row, f"The agent was just given another connection. {_ASK_AGAIN}")
    return Step("done", row=settled[0])


__all__ = [
    "ELSEWHERE",
    "Proposed",
    "Step",
    "add_alone",
    "key_card",
    "opened",
    "press",
    "propose",
    "sign_in_card",
    "signed_in",
    "wants_key",
]
