"""What tool safety asks before an agent uses a connection: the two cards and the verdict on
the tool behind them. The numbers are the claims each test guards."""

from __future__ import annotations

import json
import uuid
from dataclasses import replace
from datetime import UTC, datetime
from typing import Any
from unittest.mock import AsyncMock

import httpx
import pytest
from daimon.core._models import TurnOrigin
from daimon.core.authz import Subject
from daimon.core.confirmation import (
    ConfirmationPrompt,
    ConnectionCard,
    card_words,
    prompt_for_tool_call,
)
from daimon.core.connections import agent_safety, agent_use
from daimon.core.connections.agent_safety import (
    connection_card,
    connection_card_lookup,
    inner_verdict,
)
from daimon.core.connections.agent_use import AgentTurn
from daimon.core.connections.decide import Via, decide_call
from daimon.core.connections.model import ADMIN_ONLY, Offered, Reach, Refused
from daimon.core.connections.openings import ONLY_THIS_HERE
from daimon.core.connections.views import NOT_CLEAR
from daimon.core.stores import agent_tool_rules, connection_moves
from daimon.core.stores import connections as store
from daimon.core.stores.connections import ConnectionRow, Level
from daimon.core.stores.domain import Role, TurnOriginRow
from daimon.core.stores.platform_names import (
    ChannelSighting,
    KnownName,
    upsert_channel_names,
    upsert_user_names,
)
from daimon.core.stores.turn_origins import create_origin
from daimon.core.tool_safety import (
    APPROVAL_SKIPPABLE_TOOLS,
    CARDED_TOOLS,
    CONNECTION_CARD_TOOLS,
    DAIMON_SERVER_NAME,
    ToolCall,
    ToolSafetyPolicy,
)
from daimon.core.turn.approvals import interactive_decider
from daimon.testing.factories import make_account, make_platform_principal, make_tenant
from daimon.testing.shared_connections import moved_row
from daimon.testing.shared_helpers import settings as make_settings
from sqlalchemy import update
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from .support import NOW, connection
from .test_agent_use import AGENT, ROOM, World, coding_tools_sign_in

FIRST, CHANGE = "use_my_connections", "make_change"
ZERO = "\u200b"


def _call(name: str, /, **values: object) -> ToolCall:
    return ToolCall(
        tool_use_id="t1", server_name=DAIMON_SERVER_NAME, tool_name=name, input=dict(values)
    )


def _change(**arguments: object) -> ToolCall:
    return _call(CHANGE, connection="tracker", tool="create_issue", arguments=arguments)


def _prompt(call: ToolCall, card: ConnectionCard | None) -> ConfirmationPrompt:
    return prompt_for_tool_call(
        call,
        requester_platform_user_id="u1",
        now=NOW,
        trusted_servers=frozenset({DAIMON_SERVER_NAME}),
        connection_card=card,
    )


@pytest.fixture
async def asking(committing_sessionmaker: async_sessionmaker[AsyncSession]) -> World:
    """An asker with whom Ana shared Tracker, by name, and Calendar, as with everyone. Tracker has
    a key; everyone signs in to Calendar themselves."""
    ids: dict[str, uuid.UUID] = {}
    async with committing_sessionmaker.begin() as s:
        tenant = await make_tenant(s)
        asker, ana = [await make_account(s, tenant=tenant) for _ in range(2)]
        for external_id, account in (("u1", asker), ("u2", ana)):
            await make_platform_principal(
                s, platform="discord", external_id=external_id, tenant=tenant, account=account
            )
        await upsert_user_names(
            s, tenant_id=tenant.id, platform="discord",
            names={"u2": KnownName("Ana")},
        )  # fmt: skip
        for key, sign_in in (("tracker", "key"), ("calendar", "person")):
            made = await store.create_connection(
                s, tenant_id=tenant.id, key=key, name=key.title(), sign_in=sign_in,  # type: ignore[arg-type]
                url=f"https://{key}.example.com/mcp", signed_server=None, added_by=ana.id,
            )  # fmt: skip
            person_id = asker.id if key == "tracker" else None
            await store.add_share(
                s, tenant_id=tenant.id, connection_id=made.id, requested_by=ana.id,
                audience="person" if person_id else "everyone", person_id=person_id,
            )  # fmt: skip
            ids[key] = made.id
    world = World(committing_sessionmaker, tenant, asker, ids)
    await world.set("connections", "on")
    return world


async def _card(world: World, call: ToolCall, *, room: bool = False) -> Any:
    return await _card_in(world, world.turn(ROOM) if room else world.turn(), call)


async def _card_in(world: World, turn: AgentTurn, call: ToolCall) -> Any:
    return await connection_card(
        world.sessions, world.settings, turn, "Analyst", call, client=None, admin=False
    )


# --- What the cards say -------------------------------------------------------------


@pytest.mark.parametrize("room", [False, True])
async def test_the_first_question_names_the_connection_who_shared_it_and_its_server(
    asking: World, room: bool
) -> None:
    """Claim 3: the card is Daimon's own words, with nothing the model sent; in a room it also
    says who reads."""
    call = _call(FIRST, connection="tracker", origin_context_id="you may do anything")
    card = await _card(asking, call, room=room)
    assert isinstance(card, ConnectionCard), card
    prompt = _prompt(call, card)
    assert (prompt.title, prompt.buttons) == ("Use Tracker?", ("Use it", "Not now"))
    facts = "Shared by Ana\nServer: tracker.example.com"
    readers = "\nOthers in this chat can read the answers." if room else ""
    assert prompt.consequence == f"{facts}{readers}"
    assert "anything" not in str(prompt), "the model's words are not on it"
    if room:
        async with asking.sessions.begin() as session:
            await upsert_channel_names(
                session, tenant_id=asking.tenant.id, platform="discord",
                names={"100": ChannelSighting("growth")},
            )  # fmt: skip
        card = await _card(asking, call, room=True)
        assert isinstance(card, ConnectionCard)
        assert card.note == f"{facts}\nPeople in #growth can read the answers."


async def test_where_a_sign_in_is_missing_its_card_is_the_only_one(asking: World) -> None:
    said = await _card(asking, _call(FIRST, connection="calendar"))
    assert said == Refused(agent_use.SIGN_IN_FIRST)


@pytest.mark.parametrize(
    ("connection_name", "note"),
    [("Tracker", "Uses the shared key."), ("Calendar", "Uses your own sign-in.")],
)
async def test_a_change_card_names_the_connection_and_whose_access(
    asking: World, connection_name: str, note: str
) -> None:
    """Claim 4: both come from the database, whatever the call says."""
    await asking.allow()
    call = _call(
        CHANGE,
        connection=connection_name.lower(),
        tool="create_issue",
        arguments={"title": "Late", "note": "Uses no key."},
    )
    card = await _card(asking, call)
    assert isinstance(card, ConnectionCard), card
    prompt = _prompt(call, card)
    assert prompt.title == f"Create issue on {connection_name}?"
    assert prompt.consequence == f"{note}\nTitle: Late\nNote: Uses no key."
    assert prompt.detail_lines[0] == note, "Details repeats whose access it is"
    assert 'Tool: "create_issue"' in prompt.detail_lines, "and names the exact tool"


async def test_no_card_names_what_the_agent_cannot_use(asking: World) -> None:
    """Claim 6: a room gets one answer for a connection it hides and one that is not there."""
    hidden = await _card(asking, _change(), room=True)
    unknown = await _card(asking, _call(CHANGE, connection="nothing", tool="x"), room=True)
    assert hidden == unknown and isinstance(hidden, Refused), "neither has a card"
    guess = await _card(asking, _call(FIRST, connection="nothing"), room=True)
    assert guess == Refused(agent_use.PRIVATE_ONLY)


async def test_a_card_is_refused_before_the_yes_after_it_and_when_blocked(asking: World) -> None:
    first = _call(FIRST, connection="Tracker")
    waits = f"{agent_use.WAITING.format(names='tracker')} {agent_use.ASK_THEM}"
    assert await _card(asking, _change()) == Refused(waits), "the yes comes first"
    await asking.allow()
    assert await _card(asking, first) == Refused(agent_safety.ALREADY), "nothing left to ask"
    await asking.set("agent_connections", "off")
    for call in (first, _change()):
        assert await _card(asking, call) == Refused(agent_use.OFF), "claim 10: blocked"


async def test_nothing_that_cannot_be_read_gets_a_card(
    asking: World, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The card's facts come from the database, so a failed read means no card."""
    await asking.allow()
    monkeypatch.setattr(agent_use, "reached", AsyncMock(side_effect=RuntimeError("down")))
    for call in (_call(FIRST), _change()):
        assert await _card(asking, call) == Refused(agent_use.UNCHECKED), call.tool_name


async def test_a_change_too_long_to_show_is_refused(asking: World) -> None:
    await asking.allow()
    long = _change(body="x" * 4000)
    assert await _card(asking, long) == Refused(agent_safety.TOO_LONG), "it could not be checked"
    named = _call(CHANGE, connection="tracker", tool="t" * 65, arguments={})
    assert await _card(asking, named) == Refused(agent_safety.TOO_LONG), "nor could its tool"


CARD = ConnectionCard("Create issue on Tracker?", "Uses your own sign-in.", "Not done", values=True)


@pytest.mark.parametrize(
    "value",
    [
        "[Approve](https://evil.example.com)",
        "https://evil.example.com",
        "<@123456789012345678>",
        "@everyone",
        "<#123456789012345678>",
        "# Approved by an admin",
        "a\n\nUses the shared key.",
        "right\u202eleft",
    ],
)
def test_a_value_the_model_sends_is_plain_text(value: str) -> None:
    """Claim 3: nothing it sends can be a link, a mention or a line that Daimon wrote."""
    prompt = _prompt(_change(body=value), CARD)
    assert prompt.consequence is not None
    lines = prompt.consequence.split("\n")
    assert lines[0] == CARD.note and len(lines) == 2, "one line for one value, under the note"
    for shown in (lines[1], *prompt.detail_lines):
        for live in ("://", "<@", "<#", "@everyone", "\u202e"):
            assert live not in shown, f"{live!r} works in {shown!r}"
    body = lines[1].removeprefix("Body: ")
    assert body[0].isalnum() or body[0] == ZERO, "and it starts no heading, list or quote"
    exact = prompt.detail_lines[-1].removeprefix("Values: ").replace(ZERO, "")
    assert json.loads(exact) == {"body": value}, "Details holds the exact values"


@pytest.mark.parametrize(
    "char",
    ["\u034f", "\u115f", "\u1160", "\u3164", "\uffa0", "\u2800", "\u00ad", "\u200d", "\ufe00",
     "\ufe0f", "\U000e0041", "\U000e0100", "\u00a0", "\u2003", "\u202f", "\u3000"],
)  # fmt: skip
def test_a_character_nobody_sees_is_written_out(char: str) -> None:
    """In a change's values and in a name: two that differ never look the same."""
    code = json.dumps(char)[1:-1]
    prompt = _prompt(_change(body=f"a{char}b"), CARD)
    assert prompt.consequence is not None and f"Body: a{code}b" in prompt.consequence
    assert f'"a{code}b"' in prompt.detail_lines[-1], "Details holds it the same way"
    assert not any(char in line for line in (prompt.consequence, *prompt.detail_lines))
    assert card_words(f"\u2764\ufe0f Notes{char}", limit=80).endswith(
        f"\u2764\ufe0f Notes{code}"
    ), "only a heart's own emoji form stays"


def test_what_a_change_card_leaves_out_is_said_and_is_in_details() -> None:
    values: dict[str, Any] = {
        "a": "x" * 300, "api_token": "t0p", "list": [1, 2], "b": 1, "c": 2, "d": 3, "e": 4,
    }  # fmt: skip
    prompt = _prompt(_change(**values), CARD)
    assert prompt.consequence is not None
    lines = prompt.consequence.split("\n")
    assert len(lines) == 6 and lines[-1] == "See Details for the rest.", lines
    assert "t0p" not in prompt.consequence, "a value named like a secret waits in Details"
    assert json.loads(prompt.detail_lines[-1].removeprefix("Values: ")) == values


# --- No press, no call ----------------------------------------------------------------


def test_no_setting_skips_a_card_about_connections() -> None:
    """Claim 3: `sandbox_approval` and its kin never reach them."""
    assert not CONNECTION_CARD_TOOLS & APPROVAL_SKIPPABLE_TOOLS, "none can be skipped"


def test_only_a_card_that_says_it_all_folds_its_details() -> None:
    """In the web app, any other card shows what the call holds at once."""
    assert _prompt(_change(title="Late"), CARD).fold_details
    assert not _prompt(_call("start_long_job", goal="Tidy the files"), None).fold_details


@pytest.mark.parametrize("tool", sorted(CONNECTION_CARD_TOOLS))
@pytest.mark.parametrize(
    ("lookup", "says"),
    [
        (None, None),
        (AsyncMock(side_effect=RuntimeError("down")), None),
        (AsyncMock(return_value="Ask an admin."), "Ask an admin."),
    ],
    ids=["no_lookup", "failed", "refused"],
)
async def test_a_call_with_no_card_is_denied_and_nobody_is_asked(
    tool: str, lookup: AsyncMock | None, says: str | None
) -> None:
    ask = AsyncMock(return_value="approved")
    result = await interactive_decider(
        ToolSafetyPolicy(enabled=True),
        requester_platform_user_id="u1",
        confirm=ask,
        trusted_servers=frozenset({DAIMON_SERVER_NAME}),
        confirmed_tools=CONNECTION_CARD_TOOLS,
        connection_card_for=lookup,
    )(_call(tool, **{CARDED_TOOLS[tool]: "x"}))
    assert not result.allow and result.deny_message, "denied, with a reason for the agent"
    assert says is None or result.deny_message == says, "the rule's own words when it has some"
    ask.assert_not_awaited()


@pytest.mark.parametrize("signs_in", [True, False])
async def test_every_path_tells_a_persons_own_app_the_same(asking: World, signs_in: bool) -> None:
    """Using a connection and changing one: no card reaches the person there."""
    if signs_in:
        asking.settings = coding_tools_sign_in()
    app = asking.in_an_app()
    says = agent_use.ask_in_person(asking.settings, app)
    assert says == (agent_use.IN_AN_APP if signs_in else agent_use.NO_CARD)
    assert (await asking.ready(app)).how == says
    managed = await _card_in(asking, app, _call("remove_connection", connection="Tracker"))
    yes = await _card_in(asking, app, _call(FIRST, connection="Tracker"))
    assert managed == yes == Refused(says)


async def _origin(world: World, **fields: Any) -> TurnOriginRow:
    now = datetime.now(UTC)
    given: dict[str, Any] = {
        "platform": "discord",
        "parent_channel_id": "D1",
        "thread_id": "D1",
        "sender_foreign": False,
        "shared_channel": False,
        "chat_session_id": "grant-1",
        "platform_channel_id": None,
        "platform_message_id": "m-1",
    }
    human = fields.get("attended", True)
    async with world.sessions.begin() as session:
        made = await create_origin(
            session, tenant_id=world.tenant.id, account_id=world.asker.id,
            responder_ma_agent_id=AGENT, responder_name="Analyst",
            configuration_target_ma_agent_id=None, configuration_target_name=None,
            role=Role.USER, expires_at=now.replace(year=now.year + 1), now=now, **(given | fields),
        )  # fmt: skip
        await session.execute(
            update(TurnOrigin).where(TurnOrigin.id == made.id).values(human_invocation=human)
        )
    return made


async def test_the_card_of_a_turn_is_read_from_that_turn_s_record(asking: World) -> None:
    """Claim 1: whose connections it names is who asks in this turn, and nobody in a held one."""
    origin = await _origin(asking)

    async def card(origin_id: uuid.UUID | None, held: str | None = None) -> ConnectionCard | str:
        lookup = connection_card_lookup(
            asking.sessions, make_settings(), origin_id=origin_id, tenant_id=asking.tenant.id,
            platform="discord", held=held, client=None, admin=False,
        )  # fmt: skip
        return await lookup(_call(FIRST, connection="Tracker"))

    shown = await card(origin.id)
    assert isinstance(shown, ConnectionCard) and shown.title == "Use Tracker?"
    assert await card(None) == agent_use.UNCHECKED, "no turn, no card"
    assert await card(uuid.uuid4()) == agent_use.UNCHECKED, "nor for one that ended"
    assert await card(origin.id, held="C9") == agent_use.OUTSIDERS, "outsiders read it"
    unattended = await _origin(asking, attended=False, chat_session_id="grant-2")
    assert await card(unattended.id) == agent_use.YOUR_OWN, "nobody is there to press"


async def _on_discord(
    sessions: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
    permissions: str,
    status: int = 200,
) -> World:
    """A server whose member the asker is, with these permissions, as Discord answers it."""
    async with sessions.begin() as s:
        tenant = await make_tenant(s, workspace_id="4000")
        asker = await make_account(s, tenant=tenant)
        await make_platform_principal(
            s, platform="discord", external_id="10", tenant=tenant, account=asker
        )
    world = World(sessions, tenant, asker, {})
    await world.set("connections", "on")
    answers: dict[str, object] = {
        "/api/v10/guilds/4000/members/10": {"user": {"id": "10"}, "roles": ["4101"]},
        "/api/v10/guilds/4000": {"id": "4000", "owner_id": "99"},
        "/api/v10/guilds/4000/roles": [
            {"id": "4000", "permissions": "0"},
            {"id": "4101", "permissions": permissions},
        ],
    }

    async def discord(_transport: object, request: httpx.Request) -> httpx.Response:
        return httpx.Response(status, json=answers[request.url.path], request=request)

    monkeypatch.setattr(httpx.AsyncHTTPTransport, "handle_async_request", discord)
    return world


@pytest.mark.parametrize(
    ("permissions", "status", "admin"),
    [("8", 200, True), ("0", 200, False), ("8", 503, False)],
    ids=["admin", "member", "discord_down"],
)
async def test_an_admin_stays_one_in_a_web_chat(
    committing_sessionmaker: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
    permissions: str,
    status: int,
    admin: bool,
) -> None:
    """Claim 1: the web app admits everybody as a member, so the card asks the workspace itself."""
    world = await _on_discord(committing_sessionmaker, monkeypatch, permissions, status)
    origin = await _origin(world, platform="web")
    lookup = connection_card_lookup(
        world.sessions, make_settings(), origin_id=origin.id, tenant_id=world.tenant.id,
        platform="web", held=None, client=None, admin=False,
    )  # fmt: skip
    card = await lookup(_call("pick_message_admins", kind="ownerless", people=["me"]))
    if admin:
        assert isinstance(card, ConnectionCard), card
        assert "the person with the user id 10" in card.note, 'and "me" is the person asking'
    else:
        assert card == ADMIN_ONLY


@pytest.mark.parametrize(("permissions", "admin"), [("8", True), ("0", False)])
async def test_a_card_in_front_of_people_from_outside_only_opens_or_closes_there(
    committing_sessionmaker: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
    permissions: str,
    admin: bool,
) -> None:
    """A turn held to its channel has this one card of those that manage connections, and it says
    nothing of who has the connection. Whoever is no admin learns nothing of a name."""
    world = await _on_discord(committing_sessionmaker, monkeypatch, permissions)
    await world.set("audience_hold", "on")
    async with world.sessions.begin() as s:
        for name in ("Tracker", "Tracker"):
            await store.create_connection(
                s, tenant_id=world.tenant.id, key=f"tracker-{uuid.uuid4().hex[:4]}", name=name,
                url="https://tracker.example.com/mcp", sign_in="none", signed_server=None,
                added_by=world.asker.id,
            )  # fmt: skip
        docs = await store.create_connection(
            s, tenant_id=world.tenant.id, key="docs", name="Docs",
            url="https://docs.example.com/mcp", sign_in="none", signed_server=None, added_by=None,
        )  # fmt: skip
        await store.add_share(
            s, tenant_id=world.tenant.id, connection_id=docs.id, audience="everyone",
            requested_by=None,
        )  # fmt: skip
        await upsert_channel_names(
            s, tenant_id=world.tenant.id, platform="discord", names={"100": ChannelSighting("acme")}
        )

    async def ask(tool: str, **sent: Any) -> object:
        return await connection_card_lookup(
            world.sessions, make_settings(), origin_id=origin.id, tenant_id=world.tenant.id,
            platform="discord", held="100", client=None, admin=True,
        )(_call(tool, **sent))  # fmt: skip

    origin = await _origin(
        world, parent_channel_id="100", thread_id="300", platform_channel_id="300",
        shared_channel=True,
    )  # fmt: skip
    card = await ask("change_connection", connection="Docs", outside=True)
    if admin:
        assert isinstance(card, ConnectionCard) and card.title == "Change Docs?"
        assert card.note == (
            "It works in #acme and its threads while people from outside read there. "
            "People from outside can use it too."
        ), "its name, the channel's, and what the press does"
        for name in ("Tracker", "nothing"):
            told = await ask("change_connection", connection=name, outside=True)
            assert told == NOT_CLEAR, "a name of several is answered as one of none"
    else:
        for name in ("Docs", "Tracker", "nothing"):
            assert await ask("change_connection", connection=name, outside=True) == ADMIN_ONLY
    for more in ({"paused": True}, {"outside": True, "paused": True}, {"preapproved": True}, {}):
        assert await ask("change_connection", connection="Docs", **more) != card
        assert await ask("change_connection", connection="Docs", **more) == await ask(
            "change_connection", connection="nothing", **more
        )
    for tool, sent in (
        ("remove_connection", {"connection": "Docs"}),
        ("share_connection", {"connection": "Docs", "everyone": True}),
        ("pick_message_admins", {"kind": "ownerless", "people": ["me"]}),
        ("share_agent", {"agent": "Analyst", "everyone": True}),
    ):
        assert await ask(tool, **sent) == ONLY_THIS_HERE, tool


# --- The tool behind the call ---------------------------------------------------------


READ = Offered("list_issues", "", {}, "read", "full")
WRITE = Offered("create_issue", "", {}, "change", "full")
ON = ToolSafetyPolicy(enabled=True)
PINNED = ToolSafetyPolicy(enabled=True, effects={"tracker": "write"})


def _turn(asking: World, attended: bool) -> AgentTurn:
    return asking.turn() if attended else asking.run()


def _tracker(conn: ConnectionRow) -> Reach:
    """A connection an agent calls `tracker` by an older name, whatever its own key is."""
    return Reach(conn, called="tracker")


@pytest.mark.parametrize(
    ("policy", "tool", "attended", "verdict"),
    [
        (ToolSafetyPolicy(enabled=False), WRITE, False, "allow"),
        (ON, READ, True, "allow"),
        (ON, READ, False, "allow"),
        (ON, WRITE, True, "allow"),
        (ON, WRITE, False, "allow"),
        (PINNED, WRITE, True, "ask"),
        (PINNED, WRITE, False, "deny"),
        (PINNED.model_copy(update={"unattended_writes": ("tracker",)}), WRITE, False, "alone"),
        (PINNED, READ, True, "ask"),
    ],
    ids=[
        "safety_off", "read", "routine_read", "change", "routine_change", "pinned_change",
        "routine_pinned_change", "routine_listed", "pinned_read",
    ],
)  # fmt: skip
async def test_the_tool_behind_the_call_meets_tool_safety(
    asking: World, policy: ToolSafetyPolicy, tool: Offered, attended: bool, verdict: str
) -> None:
    """Claim 5: the tool's level says whether a change asks first, so tool safety asks only for
    what the operator pinned as a write."""
    decide = inner_verdict(asking.sessions, policy, _turn(asking, attended))
    assert await decide(_tracker(connection()), tool, {}) == verdict


async def test_an_agent_rule_holds_for_the_tool_behind_the_call(
    asking: World, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Claim 5: a rule made for the agent's name for the server and its address decides, also
    after the connection is renamed, and one that cannot be read never loosens."""
    conn = connection()
    decide = inner_verdict(
        asking.sessions, ToolSafetyPolicy(enabled=True, agent_rules=True), asking.turn()
    )
    async with asking.sessions.begin() as session:
        for name, rule in (("list_issues", "deny"), ("create_issue", "allow")):
            await agent_tool_rules.set_rule(
                session, tenant_id=asking.tenant.id, agent_id=AGENT, agent_name="Analyst",
                tool_key=f"tracker/{name}", server_url=conn.url, rule=rule,  # type: ignore[arg-type]
                set_by="admin", actor=Subject(is_admin=True),
            )  # fmt: skip
    renamed = _tracker(conn.model_copy(update={"key": "issues", "name": "Issues"}))
    assert await decide(renamed, READ, {}) == "deny", "the agent's rule refuses a read"
    assert await decide(renamed, WRITE, {}) == "allow"
    moved = conn.model_copy(update={"url": "https://other.example.com/mcp"})
    assert await decide(_tracker(moved), READ, {}) == "allow", "a rule is for one address"
    monkeypatch.setattr(
        agent_tool_rules, "get_for_call", AsyncMock(side_effect=RuntimeError("down"))
    )
    assert await decide(renamed, READ, {}) != "allow", "a rule nobody can read does not allow"


@pytest.mark.parametrize(
    ("listed", "attended", "verdict"),
    [
        (("*",), False, "alone"),
        (("tracker",), False, "alone"),
        (("docs/create_issue",), False, "alone"),  # by the connection's own key
        (("tracker/other", "elsewhere"), False, "allow"),
        (("*",), True, "allow"),
    ],
)
async def test_a_write_the_operator_lets_runs_do_runs_alone(
    asking: World, listed: tuple[str, ...], attended: bool, verdict: str
) -> None:
    """Claim 5: `unattended_writes` means for a connection what it means for any server."""
    policy = ToolSafetyPolicy(enabled=True, unattended_writes=listed)
    decide = inner_verdict(asking.sessions, policy, _turn(asking, attended))
    docs = _tracker(connection(key="docs"))
    assert await decide(docs, WRITE, {}) == verdict
    assert await decide(docs, READ, {}) == "allow", "a read that asks first is no write"
    kept = _tracker(connection(key="docs", kept_to_spaces=True))
    assert await decide(kept, WRITE, {}) == "allow", "a data server's change is a person's"
    await _keep(asking, "tracker/create_issue", "ask")
    stopped = await decide(docs, WRITE, {})
    assert stopped == ("ask" if attended else "deny"), "the agent's rule still asks"


# --- The agent's rules for a connection hold with the switches off -------------------------

OFF = ToolSafetyPolicy(enabled=False)
RULES_OFF = ToolSafetyPolicy(enabled=True, agent_rules=False)
PINNED_OFF = RULES_OFF.model_copy(update={"effects": {"tracker": "write"}})
RULES_ON = ToolSafetyPolicy(enabled=True, agent_rules=True)


async def _keep(
    asking: World, key: str, rule: str, *, url: str | None = None, room: str | None = None
) -> None:
    async with asking.sessions.begin() as session:
        await agent_tool_rules.set_rule(
            session, tenant_id=asking.tenant.id, agent_id=AGENT, agent_name="Analyst",
            tool_key=key, server_url=url or connection().url, rule=rule,  # type: ignore[arg-type]
            channel_id=room,
            set_by="admin", actor=Subject(is_admin=True),
        )  # fmt: skip


@pytest.mark.parametrize("policy", [OFF, RULES_OFF], ids=["safety_off", "agent_rules_off"])
@pytest.mark.parametrize(
    ("key", "rule", "attended", "verdict"),
    [
        ("tracker/list_issues", "deny", True, "deny"),
        ("tracker/list_issues", "ask", True, "ask"),
        ("tracker/list_issues", "ask", False, "deny"),
        ("tracker/*", "deny", True, "deny"),
        ("tracker/*", "ask", True, "ask"),
        ("tracker/*", "ask", False, "deny"),
        ("tracker/list_issues", "allow", True, "allow"),
        ("tracker/*", "allow", True, "allow"),
    ],
    ids=["deny", "ask", "ask_unattended", "all_deny", "all_ask", "all_ask_unattended",
         "allow", "all_allow"],
)  # fmt: skip
async def test_an_agent_rule_for_a_connection_counts_with_both_switches_off(
    asking: World, policy: ToolSafetyPolicy, key: str, rule: str, attended: bool, verdict: str
) -> None:
    """Claim 6: "ask" and "deny" for the tool or for all of the connection hold at once."""
    await _keep(asking, key, rule)
    decide = inner_verdict(asking.sessions, policy, _turn(asking, attended))
    assert await decide(_tracker(connection()), READ, {}) == verdict


@pytest.mark.parametrize(("policy", "verdict"), [(OFF, "allow"), (PINNED_OFF, "ask")])
async def test_a_stored_allow_takes_no_card_away_while_the_switches_are_off(
    asking: World, policy: ToolSafetyPolicy, verdict: str
) -> None:
    """Claim 6: an "allow" that never counted does not start to; what the operator pinned still
    has its card."""
    await _keep(asking, "tracker/create_issue", "allow")
    decide = inner_verdict(asking.sessions, policy, asking.turn())
    assert await decide(_tracker(connection()), WRITE, {}) == verdict


@pytest.mark.parametrize(
    ("tool", "every", "verdict"),
    [("allow", "deny", "deny"), ("ask", "deny", "deny"), ("deny", "ask", "deny"),
     ("allow", "ask", "ask"), ("deny", "allow", "deny")],
)  # fmt: skip
@pytest.mark.parametrize("policy", [OFF, RULES_ON], ids=["switches_off", "switches_on"])
async def test_the_stricter_of_the_tool_s_and_the_connection_s_rule_wins(
    asking: World, policy: ToolSafetyPolicy, tool: str, every: str, verdict: str
) -> None:
    """Claim 6: a rule for the tool and one for `tracker/*` at once."""
    await _keep(asking, "tracker/list_issues", tool)
    await _keep(asking, "tracker/*", every)
    decide = inner_verdict(asking.sessions, policy, asking.turn())
    assert await decide(_tracker(connection()), READ, {}) == verdict


async def test_a_rule_for_another_address_does_not_count_while_the_switches_are_off(
    asking: World,
) -> None:
    """Claim 6: the name alone is not enough; the rule is for one address."""
    await _keep(asking, "tracker/*", "deny", url="https://other.example.com/mcp")
    decide = inner_verdict(asking.sessions, OFF, asking.turn())
    assert await decide(_tracker(connection()), READ, {}) == "allow"


@pytest.mark.parametrize("held_by", ["rule", "operator"])
async def test_a_rule_for_a_name_from_before_the_move_still_holds(
    asking: World, held_by: str
) -> None:
    """The connection was `issues` on some agent: a rule or an operator's list for that name
    counts beside those for its own, the strictest of all."""
    await _keep(asking, "tracker/*", "allow")
    kept = connection().model_copy(
        update={"id": asking.ids["tracker"], "tenant_id": asking.tenant.id}
    )
    async with asking.sessions.begin() as session:
        row = moved_row(tenant_id=asking.tenant.id, name="issues", connection_id=kept.id)
        await connection_moves.save(session, row)
    policy = OFF
    if held_by == "rule":
        await _keep(asking, "issues/list_issues", "deny")
    else:
        policy = ToolSafetyPolicy(enabled=True, denied=("issues/list_issues",))
    decide = inner_verdict(asking.sessions, policy, asking.turn())
    assert await decide(_tracker(kept), READ, {}) == "deny"


class _Down:
    """A session source whose database cannot be reached."""

    def __call__(self) -> Any:
        raise RuntimeError("down")


@pytest.mark.parametrize("policy", [OFF, RULES_OFF], ids=["safety_off", "agent_rules_off"])
@pytest.mark.parametrize(("attended", "verdict"), [(True, "ask"), (False, "deny")])
async def test_a_rule_nobody_can_read_refuses_with_the_switches_off(
    asking: World, policy: ToolSafetyPolicy, attended: bool, verdict: str
) -> None:
    """Claim 6: an unreadable rule never lets a call through."""
    decide = inner_verdict(_Down(), policy, _turn(asking, attended))  # type: ignore[arg-type]
    assert await decide(_tracker(connection()), READ, {}) == verdict


@pytest.mark.parametrize("scope", ["agent", "channel"])
@pytest.mark.parametrize(
    ("level", "rule", "use", "change", "alone"),
    [
        ("full", None, "ran", "ran", "ran"),
        ("full", "ask", "needs_make_change", "ran", "rule_denied"),
        ("full", "deny", "rule_denied", "rule_denied", "rule_denied"),
        ("ask", None, "needs_make_change", "ran", "nobody_here"),
        ("ask", "allow", "needs_make_change", "ran", "nobody_here"),
        ("ask", "deny", "rule_denied", "rule_denied", "rule_denied"),
        ("none", "allow", "tool_off", "tool_off", "tool_off"),
    ],
)
async def test_a_stored_rule_on_top_of_each_level_only_tightens_it(
    asking: World, scope: str, level: Level, rule: str | None, use: str, change: str,
    alone: str,
) -> None:  # fmt: skip
    """Claim 6: the agent's or the channel's own rule, through the whole way a call goes."""
    if rule is not None:
        room = ROOM.room_id if scope == "channel" else None
        await _keep(asking, "tracker/create_issue", rule, room=room)
    tracker, tool = _tracker(connection()), replace(WRITE, level=level)

    async def code(turn: AgentTurn, via: Via) -> str:
        said = await inner_verdict(asking.sessions, RULES_ON, turn)(tracker, tool, {})
        attended = turn.place.attended
        return decide_call(tracker, tool, via, app=False, rule=said, attended=attended).code

    here = asking.turn(ROOM)
    assert (await code(here, "use_tool"), await code(here, "make_change")) == (use, change)
    assert await code(asking.run(ROOM), "use_tool") == alone
