"""One request card connects a server for a person, enters a shared key or signs them in: what
the card says, and every rule of its press.

`propose` runs in the tool call: it contacts the server and works out the card. `press` runs
when its person answers, in whichever adapter drew it, and says what to do next (`Step`). The
first press answers everything: who the connection is for, and that the agent may use it in this
conversation. It does what the card showed, no more, and all it writes is one transaction. A key
or a sign-in in the browser follows the press, and ends the same way (`signed_in`).

An adapter draws the card (`posted_controls.card_for_request`), and on a press opens the key
form where `wants_key`, else answers the chat app first and then calls `press`. It never decides
anything. Where the chat app is answered before the press is acted on, `hold` keeps the press
first and `held` finds one whose process died.
"""

from __future__ import annotations

import uuid
from collections.abc import Iterable, Sequence
from dataclasses import dataclass
from datetime import timedelta
from typing import Final, Literal, cast

import httpx
import structlog
from daimon.core.connections import keys, look, requests, review, sign_in
from daimon.core.connections.access import reachable
from daimon.core.connections.calls import CallDeps
from daimon.core.connections.connect_card import (
    CONNECT_KINDS,
    Choice,
    Shown,
    actions,
    plain,
    shown_of,
)
from daimon.core.connections.here import Here
from daimon.core.connections.model import (
    GONE,
    Actor,
    Outcome,
    Person,
    Refused,
    keys_missing,
    manages,
    shown_host,
)
from daimon.core.connections.presser import Presser, actor_of
from daimon.core.connections.review import Listed
from daimon.core.connections.upstream import NeedsSignIn, plan_upstream
from daimon.core.dm_access import private_chat_over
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
from daimon.core.stores.connection_consents import ConsentKey, private_key
from daimon.core.stores.connections import ConnectionRow
from daimon.core.stores.domain import CredentialRequestRow, McpOAuthFlowRow
from sqlalchemy.ext.asyncio import AsyncSession

log = structlog.get_logger(__name__)

HAVE_IT: Final = (
    "They have this server already. If what_can_i_use does not list it, call use_my_connections "
    "with its address."
)
#: What a chat app tells the presser of a connection's card.
UNAVAILABLE: Final = "Connections are not set up on this Daimon yet. Ask whoever runs this Daimon."
FAILED: Final = "Something went wrong. Nothing was saved. Try again."
LINK_FOR: Final = "Sign in to {server}. This link is yours alone and works for ten minutes."
LINK_NOT_SENT: Final = "The sign-in link could not be sent. Ask Daimon to connect it again."
NO_KEY: Final = "This connection has no saved key yet. Ask who added it, or an admin."
_ASK_AGAIN: Final = "Ask Daimon to connect it again."
_ADDED: Final = f"This server was added while the card was open. {_ASK_AGAIN}"
_NAMES: Final = 12
#: How long a held press may take before it counts as lost. More than a press ever takes.
_HELD_FOR: Final = timedelta(minutes=1)
_SETTLED: Final[dict[str | None, CardState]] = {
    None: "received",
    "applied": "applied",
    "replaced_by_newer": "replaced",
    "expired": "expired",
    "expired_card_pending": "expired",
    "expired_card_updated": "expired",
}


@dataclass(frozen=True, slots=True)
class Proposed:
    """A card to post: the server's name and address, the connection it is where one exists, what
    the card shows and its kind."""

    name: str
    url: str
    connection_id: uuid.UUID | None
    shown: Shown
    kind: Literal["connect", "connection_sign_in"] = "connect"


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


_SECOND: Final = Step("refused", ALREADY_USED_MESSAGE)


class _Stop(Exception):
    """Undo the press; the person reads why. `settle` ends the card too."""

    def __init__(self, text: str, *, settle: bool = True) -> None:
        super().__init__(text)
        self.text = text
        self.settle = settle


# What the card says


async def known(deps: CallDeps, actor: Actor, url: str) -> tuple[ConnectionRow | None, bool]:
    """The connection at this address the asker may use, their own first, and whether they manage
    it. One that somebody else added for themselves is not theirs to find, nor an admin's: they
    connect their own."""
    person, sessions = actor.person, deps.upstream.sessions
    async with sessions() as session:
        rows = await store.list_connections(session, tenant_id=person.tenant_id)
    same = [c for c in rows if c.signed_server is None and same_mcp_url(c.url, url)]
    if not same:
        return None, False
    conn = next((c for c in same if c.added_by == person.account_id), None)
    if conn is None:
        now = deps.upstream.clock()
        reached = {r.connection.id for r in await reachable(sessions, person, now=now)}
        conn = next((c for c in same if c.id in reached), None)
    return conn, conn is not None and manages(actor, conn)


async def propose(
    deps: CallDeps, actor: Actor, *, url: str, name: str | None, here: Here
) -> Proposed | Refused:
    """The card that connects the server at `url`, for the asker, where they ask (`here`). The
    server is contacted once every rule that needs no answer from it has passed."""
    wanted = plain(name or "") or look.name_for(url)
    if (refusal := requests.new_refusal(deps.changes, wanted, url)) is not None:
        return refusal
    conn, managed = await known(deps, actor, url)
    if conn is not None:
        needs = await still_needs(deps, actor.person, conn)
        if needs is None:
            return Refused(HAVE_IT)
        if needs == "sign_in":
            return await sign_in_card(deps, actor, conn, here=here)
        return key_card(conn) if managed else Refused(NO_KEY)
    found = await look.look(deps, url)
    if isinstance(found, Refused):
        return found
    if (missing := keys_missing(deps.upstream.fernet, found.sign_in)) is not None:
        return Refused(missing)
    if found.sign_in == "person" and deps.app_root_url is None:
        return Refused(sign_in.SIGN_IN_NOT_SET_UP)
    # An admin's share approves tools, so their card says which where the server lists them.
    # A server that lists none before a key or a sign-in has none to name: they wait.
    notes = review.tool_notes(found.listed) if actor.admin and found.sign_in == "none" else []
    return Proposed(
        wanted,
        url,
        None,
        Shown(
            sign_in=found.sign_in,
            address=url,
            needs={"key": "key", "person": "sign_in"}.get(found.sign_in),  # pyright: ignore[reportArgumentType]
            conversation=here.conversation,
            stands=here.stands,
            readers=here.readers,
            space_id=None if here.space is None else here.space[0],
            space="" if here.space is None else here.space[1],
            admin=actor.admin,
            approves=_approved((note.name, note.kind == "read") for note in notes),
            named=tuple(note.digest for note in notes),
        ),
    )


def _approved(tools: Iterable[tuple[str, bool]]) -> tuple[str, ...]:
    """What an admin's share approves, by each tool's name and whether it gets full access."""
    full: list[str] = []
    ask: list[str] = []
    for name, reads in tools:
        (full if reads else ask).append(name)
    levels = (("with full access", full), ("that ask first", ask))
    return tuple(
        f"Sharing it approves tools {how}: {_some(these)}" for how, these in levels if these
    )


def _some(names: Sequence[str]) -> str:
    """The names a card has room for, and how many more there are."""
    shown = ", ".join(plain(name) for name in names[:_NAMES])
    more = len(names) - _NAMES
    return f"{shown} and {more} more" if more > 0 else shown


async def add_alone(
    deps: CallDeps, actor: Actor, *, url: str, name: str | None, once: bool = False
) -> Outcome:
    """Add the server at `url` for the person alone, from the web app and from a person's own
    coding tool (`add_connection`): no agent asks and there is no card. A server that does not
    answer adds nothing; the server says how people sign in. A coding tool may send a call
    again while the first still runs, so it adds a server `once`."""
    wanted = plain(name or "") or look.name_for(url)
    if (refusal := requests.new_refusal(deps.changes, wanted, url)) is not None:
        return refusal
    found = await look.look(deps, url)
    if isinstance(found, Refused):
        return found
    if found.sign_in == "person" and deps.app_root_url is None:
        return Refused(sign_in.SIGN_IN_NOT_SET_UP)
    return await requests.add(
        deps.changes, actor, name=wanted, url=url, sign_in=found.sign_in, once=once
    )


async def still_needs(
    deps: CallDeps, person: Person, conn: ConnectionRow
) -> Literal["key", "sign_in"] | None:
    if conn.sign_in == "key":
        return "key" if conn.key_ciphertext is None else None
    if conn.sign_in != "person":
        return None
    plan = await plan_upstream(deps.upstream, person, conn)
    return "sign_in" if isinstance(plan, NeedsSignIn) else None


def key_card(conn: ConnectionRow) -> Proposed:
    """The card that asks for a new shared key."""
    shown = Shown(sign_in="key", address=shown_host(conn), needs="key", connects=False)
    return Proposed(conn.name, conn.url, conn.id, shown)


async def sign_in_card(
    deps: CallDeps, actor: Actor, conn: ConnectionRow, *, here: Here
) -> Proposed | Refused:
    """The card for a person's own account on a connection that is there."""
    if (refusal := await sign_in.sign_in_refusal(deps, actor, conn.id)) is not None:
        return refusal
    if await still_needs(deps, actor.person, conn) is None:
        return Refused(HAVE_IT)
    shown = Shown(
        sign_in=conn.sign_in,
        address=shown_host(conn),
        needs="sign_in",
        conversation=here.conversation,
        stands=here.stands,
        readers=here.readers,
    )
    return Proposed(conn.name, conn.url, conn.id, shown, "connection_sign_in")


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
    return row, card_for_request(row, state=state)


# The press


def wants_key(row: CredentialRequestRow, choice: str | None) -> bool:
    """Whether a press on this button opens the key form. Pure, so an adapter can open it in the
    moment it has."""
    shown = shown_of(row)
    asks = row.kind == "connect" and shown is not None and shown.needs == "key"
    return asks and choice != "cancel"


async def press(
    deps: CallDeps,
    who: Actor | Presser,
    token: str,
    *,
    choice: str | None = None,
    key: str | None = None,
) -> Step:
    """Answer one press on a connection's card, as `who` pressed (their admin standing read
    now). `choice` is the button's, and `key` what they typed into the form that followed it.
    It may contact the server, so the adapter answers the chat app first."""
    actor = await actor_of(deps.upstream.sessions, who)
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
    offered = [action.choice for action in actions(row.kind, shown_of(row))]
    if choice not in offered:
        return Step("refused", NO_LONGER_VALID_MESSAGE)
    if choice == "cancel":
        ended = await _end(deps, row, "declined")
        return Step("done", row=ended, state="refused") if ended else _SECOND
    if wants_key(row, choice) and key is None:
        return Step("form")
    try:
        return await _answer(deps, actor, row, choice=cast(Choice | None, choice), key=key)
    except _Stop as stop:
        if not stop.settle:
            return Step("refused", stop.text)
        ended = await _end(deps, row, "policy_refused")
        return Step("refused", stop.text, row=ended, state="refused") if ended else _SECOND


async def lapsed(deps: CallDeps, platform: str) -> list[CredentialRequestRow]:
    """The cards of `platform` whose person was given a sign-in link that ran out unused, ended
    now as expired, each once. The adapter draws each one in state `expired`, which says how to
    ask again."""
    async with deps.upstream.sessions.begin() as session:
        return await forms.expire_lapsed_sign_in_cards(
            session,
            platform=platform,
            kinds=tuple(CONNECT_KINDS),
            now=deps.upstream.clock(),
        )


async def hold(deps: CallDeps, row: CredentialRequestRow, choice: Choice) -> bool:
    """Keep a press before the chat app is answered and `press` runs, so it outlives the process.
    False where the card is over or a press on it is being answered."""
    now = deps.upstream.clock()
    async with deps.upstream.sessions.begin() as session:
        return await forms.hold_press(
            session, token=row.token, choice=choice, now=now, stale=now - _HELD_FOR
        )


async def let_go(deps: CallDeps, row: CredentialRequestRow) -> None:
    """The held press failed and saved nothing: its person presses again."""
    async with deps.upstream.sessions.begin() as session:
        await forms.drop_press(session, token=row.token)


async def held(deps: CallDeps, platform: str) -> list[tuple[CredentialRequestRow, Choice]]:
    """The presses on `platform` that were kept and never answered, for the caller to `press`
    now. A press that is still running loses nothing: a card is spent once."""
    now = deps.upstream.clock()
    async with deps.upstream.sessions.begin() as session:
        rows = await forms.claim_held_presses(
            session, platform=platform, now=now, stale=now - _HELD_FOR
        )
    found = [(row, shown_of(row)) for row in rows]
    return [(row, shown.pressed) for row, shown in found if shown and shown.pressed]


def _expired(row: CredentialRequestRow) -> str:
    return expired_message(
        kind="connect" if row.kind == "connect" else "connection_sign_in",
        agent_name=row.target_name or "the agent",
        responder_name=row.responder_name or "Daimon",
        target=row.target,
    )


async def _end(
    deps: CallDeps, row: CredentialRequestRow, outcome: Literal["declined", "policy_refused"]
) -> CredentialRequestRow | None:
    """Nothing was done and the card is over. Nothing goes on: the person asks again. None, with
    nothing changed, where another press answered the open card meanwhile."""
    async with deps.upstream.sessions.begin() as session:
        spent = await forms.consume_credential_request(
            session, token=row.token, now=deps.upstream.clock()
        )
        if spent is None and row.used_at is None:
            return None
        await forms.set_credential_request_outcome(session, token=row.token, outcome=outcome)
    return row.model_copy(update={"outcome": outcome})


async def _answer(
    deps: CallDeps,
    actor: Actor,
    row: CredentialRequestRow,
    *,
    choice: Choice | None,
    key: str | None,
) -> Step:
    shown = shown_of(row)
    assert shown is not None, "a connection's card is posted with what it shows"
    if (over := await _chat_over(deps, row)) is not None:
        raise _Stop(over)
    shown = shown.model_copy(
        update={"choice": choice, "admin": actor.admin, "pressed": None, "pressed_at": None}
    )
    person, now = actor.person, deps.upstream.clock()
    conn = await _still(deps, actor, row, shown)
    if (missing := keys_missing(deps.upstream.fernet, shown.sign_in)) is not None:
        raise _Stop(missing)
    keyed = None if key is None else await _tried(deps, row, conn, key)
    listed = keyed.listed if keyed is not None else await _heard(deps, row, conn, shown)
    signs_in = shown.sign_in == "person" and (
        conn is None or await still_needs(deps, person, conn) == "sign_in"
    )
    if signs_in and deps.app_root_url is None:
        raise _Stop(sign_in.SIGN_IN_NOT_SET_UP)
    async with deps.upstream.sessions.begin() as session:
        spent = await forms.consume_credential_request(session, token=row.token, now=now)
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
            )
            if isinstance(made, Refused):
                raise _Stop(made.text)
            conn = made
        if keyed is not None:
            await keys.keep(session, deps.upstream, conn, keyed)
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
    log.info("connection.connect_pressed", kind=row.kind, connection_id=str(conn.id))
    return Step("done", row=row)


async def _chat_over(deps: CallDeps, row: CredentialRequestRow) -> str | None:
    """Why the private conversation of this card can't go on any more; None anywhere else."""
    async with deps.upstream.sessions() as session:
        return await private_chat_over(
            session,
            tenant_id=row.tenant_id,
            account_id=row.account_id,
            platform=row.platform,
            scope_id=row.origin_thread_id or "",
        )


async def _still(
    deps: CallDeps, actor: Actor, row: CredentialRequestRow, shown: Shown
) -> ConnectionRow | None:
    """The connection the card is for, as it is now: None for a new one."""
    if row.connection_id is None:
        if (await known(deps, actor, row.mcp_server_url or ""))[0] is not None:
            raise _Stop(_ADDED)
        return None
    async with deps.upstream.sessions() as session:
        conn = await store.get_connection(
            session, tenant_id=row.tenant_id, connection_id=row.connection_id
        )
    if conn is None or conn.sign_in != shown.sign_in:
        raise _Stop(GONE)
    if row.kind == "connection_sign_in":
        refusal = await sign_in.sign_in_refusal(deps, actor, conn.id)
        if refusal is not None:
            raise _Stop(refusal.text)
        return conn
    if (refusal := keys.key_refusal(deps.changes, actor, conn)) is not None:
        raise _Stop(refusal.text)
    return conn


async def _tried(
    deps: CallDeps, row: CredentialRequestRow, conn: ConnectionRow | None, key: str
) -> keys.Keyed:
    """The key just entered, tried at the server (`keys.check`). A refused one leaves the card
    to be pressed again."""
    url = (conn.url if conn is not None else row.mcp_server_url) or ""
    checked = await keys.check(deps.upstream, plain(row.target), url, key)
    if isinstance(checked, Refused):
        raise _Stop(checked.text, settle=False)
    return checked


async def _heard(
    deps: CallDeps, row: CredentialRequestRow, conn: ConnectionRow | None, shown: Shown
) -> tuple[Listed, ...]:
    """What a new server that wants no sign-in lists at the press. A server that is down or slow
    holds nothing up: its tools are read later."""
    if conn is not None or shown.sign_in != "none":
        return ()
    try:
        return await look.listing(deps.upstream, row.mcp_server_url or "", None)
    except McpCallError as err:
        if err.kind == "refused" and err.status in (401, 403):
            raise _Stop(f"{plain(row.target)} asks for a sign-in now. {_ASK_AGAIN}") from None
        log.info("connection.connect_not_listed", failure=err.kind)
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
    await review.note_listing(session, conn, listed)
    if shown.choice == "everyone":
        shown = await _share(session, deps, person, shown, conn)
    row = await forms.record_press(
        session,
        token=row.token,
        connection_id=conn.id,
        shown=shown.model_dump(mode="json"),
        mcp_server_url=row.mcp_server_url,
        outcome="applied",
    )
    if shown.conversation is not None:
        agent_id = row.target_ma_agent_id or ""
        key = (
            private_key(tenant_id=conn.tenant_id, account_id=person.account_id, agent_id=agent_id)
            if shown.stands
            else ConsentKey(
                conn.tenant_id,
                person.account_id,
                agent_id,
                row.platform or person.platform,
                shown.conversation,
            )
        )
        await connection_consents.allow(session, key, conn.id)
    await requests.go_on(session, row, deps.upstream.clock())
    return row


async def _share(
    session: AsyncSession, deps: CallDeps, person: Person, shown: Shown, conn: ConnectionRow
) -> Shown:
    """Share the new connection as the press said, and what the card says of it then. An admin's
    share stands at once and approves the tools the card named. Any other tool, such as all of
    them where the server lists none before a key or a sign-in, waits as one request to the
    admins. A Space that is gone leaves the connection theirs alone."""
    waiting = await requests.waiting_tools(session, conn)
    named = shown.named or ()
    shared = await requests.share_in(
        session,
        Actor(person, shown.admin),
        conn.id,
        audience="space" if shown.space_id else "everyone",
        space_id=shown.space_id,
        named=named,
        now=deps.upstream.clock(),
    )
    if isinstance(shared, Refused):
        return shown.model_copy(update={"choice": "me"})
    approved = [t for t in waiting if t.digest in named]
    lines = _approved([(tool.name, tool.level == "full") for tool in approved])
    return shown.model_copy(update={"approves": lines if shown.admin else ()})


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
    is finished, in one transaction. The press checked who they are minutes ago. Refused where
    their private conversation ended meanwhile. Raises what `sign_in.complete` raises."""
    if (over := await _chat_over(deps, row)) is not None:
        return Step("refused", over, row=await _end(deps, row, "policy_refused"), state="refused")
    shown = shown_of(row)
    assert shown is not None and deps.upstream.fernet is not None, "the press checked both"
    settled: list[CredentialRequestRow] = []

    async def prepare(token: str) -> sign_in.Work:
        try:
            listed = await look.listing(deps.upstream, flow.mcp_server_url, token)
        except McpCallError as err:
            log.info("connection.connect_not_listed", failure=err.kind)
            listed = ()

        async def finish(session: AsyncSession, conn: ConnectionRow) -> None:
            person = Person(
                row.tenant_id, row.account_id, row.platform or "", row.requester_platform_user_id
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
    return Step("done", row=settled[0])


__all__ = [
    "FAILED",
    "HAVE_IT",
    "LINK_FOR",
    "LINK_NOT_SENT",
    "NO_KEY",
    "Proposed",
    "Step",
    "UNAVAILABLE",
    "add_alone",
    "held",
    "hold",
    "key_card",
    "known",
    "lapsed",
    "let_go",
    "opened",
    "press",
    "propose",
    "sign_in_card",
    "signed_in",
    "still_needs",
    "wants_key",
]
