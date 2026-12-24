"""A change through a data server's connection: the card of the server's own tool, a press that
covers exactly that change, and at full access no card but the same proof."""

from __future__ import annotations

import asyncio
import json
from collections.abc import AsyncIterator, Awaitable, Callable, Sequence
from dataclasses import dataclass, field, replace
from datetime import UTC, datetime
from typing import Any

import httpx
import jwt
import pytest
from anthropic.types.beta import BetaManagedAgentsAgent
from daimon.adapters.discord.room_write_approval import RoomWriteApprovals
from daimon.adapters.mcp.server import create_mcp_app
from daimon.core.confirmation import ConfirmationAnswer, ConfirmationPrompt
from daimon.core.connections import review
from daimon.core.connections.agent_use import ASK_FIRST
from daimon.core.door_approval import WRITE_ALREADY_DONE
from daimon.core.mcp_server_url import session_mcp_url
from daimon.core.ops_events import drain_ops_events
from daimon.core.session_snapshot import SessionSnapshot
from daimon.core.stores import connections, mux_state
from daimon.core.stores.domain import Role, WriteProofRow
from daimon.core.turn import persistence, run
from daimon.core.turn.approvals import RoomWriteHost
from daimon.core.turn.outcomes import drain_outcomes
from daimon.core.turn_origin import turn_origin
from daimon.testing.asgi import call_mcp_tool
from daimon.testing.builders import plain_turn_deps
from daimon.testing.ma_models import ma_environment
from daimon.testing.turn_fakes import run_prepared
from mux.testing.drivers.anthropic.ma import (
    MARouter,
    build_fake_anthropic,
    list_response,
    send_events_response,
    sse_response,
)

from packages.adapters.discord.tests.test_room_write_approval import (
    DiscordTransport,
    _buttons,
    _text,
)
from packages.core.tests.conftest import origin_clock as origin_clock
from packages.core.tests.stores.test_discord_raw_facts import GUILD
from packages.core.tests.test_door_decision import AGENT_PATH, MESSAGE, SESSION_PATH, SMALL
from packages.core.tests.test_door_decision import read_setup as read_setup
from packages.core.tests.test_door_issue import _rows
from packages.core.tests.test_signed_evidence import AGENT, ASKER, GENERAL, THREAD, _at
from packages.core.tests.test_signed_evidence import certified_room as certified_room
from packages.core.tests.test_signed_evidence import sessions as sessions
from packages.core.tests.turn.conftest import (
    make_agent_message,
    make_mcp_tool_result,
    make_mcp_tool_use,
    make_requires_action,
    make_status_idle,
)
from packages.core.tests.turn.test_run_prepared_turn import (
    _admission,
    _prepared_turn,
    with_invocation,
)

from .test_door_relay import CALL, PATH, RESULT, _json_reply
from .test_door_relay import signed_call as signed_call
from .test_door_relay import wire as wire
from .test_door_sender import TOOLS, Both, _broken, _declared, _north
from .test_door_sender import both as both
from .test_personal_decision import evidence_time as evidence_time

pytestmark = pytest.mark.parametrize("read_setup", [True], indirect=True)

FIRST = {"connection": "tools", "tool": "revise", "arguments": {"name": "First"}}
LISTED = [*TOOLS, {"name": "revise", "description": "Revise", "inputSchema": {"type": "object"}}]


def said(results: Sequence[dict[str, Any]]) -> list[str]:
    return ["failed" if result.get("isError") else "done" for result in results]


@dataclass
class Chat:
    """One turn of the agent in a public thread, with Daimon's own tools and nothing attached."""

    both: Both
    transport: DiscordTransport
    before: tuple[SessionSnapshot, dict[str, Any]]
    results: list[dict[str, Any]] = field(default_factory=list[dict[str, Any]])
    decisions: list[dict[str, Any]] = field(default_factory=list[dict[str, Any]])
    history: list[dict[str, Any]] = field(default_factory=list[dict[str, Any]])
    stream: list[dict[str, Any]] = field(default_factory=list[dict[str, Any]])
    confirmed: Callable[[dict[str, Any]], Awaitable[None]] | None = None
    reply: Any = None
    turns: int = 0
    other_cards: list[ConfirmationPrompt] = field(default_factory=list[ConfirmationPrompt])

    async def level(self, level: str) -> None:
        room = self.both.setup.room
        async with room.sessions.begin() as db:
            await connections.set_tool(
                db, tenant_id=room.tenant_id, connection_id=self.both.id, name="revise",
                level=level, by=self.both.setup.origin.account_id, now=datetime.now(UTC),
            )  # fmt: skip

    async def rows(self) -> list[WriteProofRow]:
        return await _rows(self.both.setup)

    def cards(self) -> list[str]:
        return [_text(view) for view in self.transport.sent]

    async def turn(
        self,
        *calls: tuple[str, dict[str, Any]],
        press: int | None = 0,
        sent: Sequence[tuple[str, dict[str, Any]]] | None = None,
        at_once: bool = False,
        after_press: Callable[[], Awaitable[None]] | None = None,
    ) -> None:
        """Run a turn whose session asks for `calls`. Each is made once the turn answers its
        pause; `sent` makes these instead. `press` is the button pressed on each card,
        None to stop the turn there."""
        setup = self.both.setup
        self.turns += 1
        if self.turns == 1:  # the record's own turn is over
            async with setup.sessions.begin() as db:
                await mux_state.release_lease(db, setup.lease)
        made = list(sent or calls)
        message = str(int(MESSAGE) + self.turns)
        events: list[Any] = []
        for number, (tool, arguments) in enumerate(calls):
            use = f"tu_{self.turns}_{number}"
            events += [
                make_mcp_tool_use(
                    event_id=use,
                    name=tool,
                    mcp_server_name="tools" if tool == "revise" else "daimon-mcp",
                    input=arguments,
                ),
                make_status_idle(
                    event_id=f"pause_{number}", stop_reason=make_requires_action(event_ids=[use])
                ),
                make_mcp_tool_result(event_id=f"r_{number}", mcp_tool_use_id=use, text="done"),
            ]
        events += [
            make_agent_message(event_id="answer", text="Finished"),
            make_status_idle(event_id="end"),
        ]

        async def make(tool: str, arguments: dict[str, Any]) -> None:
            if tool == "revise":
                self.results.append(await self.at_address(tool, arguments))
                return
            self.results.append(await self.call(tool, arguments, elsewhere=at_once))

        async def confirmed(item: dict[str, Any]) -> None:
            self.decisions.append(item)
            call = next(e for e in events if e.id == item["tool_use_id"])
            self.history.append(call.model_dump(mode="json"))
            at = datetime.now(UTC).isoformat()
            self.history.append(item | {"id": f"answer_{call.id}", "processed_at": at})
            if item["result"] != "allow":
                made.pop(0)
                return
            if after_press is not None:
                await after_press()
            now = [made.pop(0) for _ in range(len(made) if at_once else 1)]
            await asyncio.gather(*(make(*each) for each in now))
            result = make_mcp_tool_result(event_id=f"r_{call.id}", mcp_tool_use_id=call.id)
            self.history.append(result.model_dump(mode="json"))

        self.stream, self.confirmed = [event.model_dump(mode="json") for event in events], confirmed
        client = self.both.client
        settings, identity = self.both.settings, setup.issued.credential
        root = str(settings.mcp.public_url)
        deps = plain_turn_deps(client, setup.sessions, settings=settings, public_url=root)
        admission = with_invocation(
            _admission(
                account_id=identity.account_id,
                agent=BetaManagedAgentsAgent.model_validate(setup.saved),
                env=ma_environment(),
                memory_read_only=True,
            ),
            identity.tenant_id,
            human=True,
            external_user_id=ASKER,
            channel_id=GENERAL,
            thread_id=THREAD,
        )
        admission = replace(
            admission, origin_channel_id=GENERAL, origin_thread_id=THREAD, budget_channel_id=SMALL
        )
        prepared = replace(
            _prepared_turn(
                deps=deps,
                admission=admission,
                tenant_id=identity.tenant_id,
                external_user_id=ASKER,
                ma_session_id=setup.mapping.ma_session_id,
                mapping_id=setup.mapping.id,
                session_account_id=identity.account_id,
            ),
            snapshot=setup.snapshot,
        )
        cards = RoomWriteApprovals()

        async def show(issued: Any, server: Any, stopped: asyncio.Event) -> Any:
            return await cards.wait_for_answer(
                issued,
                server=server,
                thread=self.transport,
                sessions=setup.sessions,
                apply_live=issued.apply_live,
                stopped=stopped,
                db_clock=setup.clock.read,
            )

        async def pressed(view: Any) -> None:
            if press is None:
                stop.set()
                return
            button = _buttons(view)[press]
            row = next(r for r in await self.rows() if r.id.hex == button.custom_id.split(":")[1])
            click = self.transport.click(
                button, user=int(ASKER), message=int(row.card.message_ids[-1])
            )
            presses.append(asyncio.create_task(cards.handle_press(click)))

        presses: list[asyncio.Task[Any]] = []
        stop = asyncio.Event()
        self.transport.before_enable_ack = pressed
        async with (
            asyncio.timeout(20),
            turn_origin(
                setup.sessions,
                tenant_id=identity.tenant_id,
                account_id=identity.account_id,
                platform="discord",
                parent_channel_id=GENERAL,
                thread_id=THREAD,
                public_thread=True,
                responder_ma_agent_id=AGENT,
                responder_name="reader",
                role=Role.USER,
                sender_foreign=False,
                shared_channel=False,
                platform_channel_id=THREAD,
                platform_message_id=message,
                direct_mention_message_id=message,
                direct_mention_user_id=ASKER,
                mention_check=lambda: True,
            ),
        ):
            outcome = await run_prepared(
                deps,
                prepared,
                tenant_id=identity.tenant_id,
                thread_id=THREAD,
                external_user_id=ASKER,
                user_message="@Daimon Save this change",
                direct_mention_message_id=message,
                mention_check=lambda: True,
                room_write=RoomWriteHost(setup.discord.reader, show),
                attended=True,
                cancel=stop,
                confirm_write=self._other_card,
                now=setup.clock.now,
            )
        assert outcome.state.error is None
        await asyncio.gather(
            *presses, *run._PENDING_FINALIZERS, *persistence._PENDING_FINALIZERS,
            drain_outcomes(), drain_ops_events(),
        )  # fmt: skip

    async def _other_card(self, prompt: ConfirmationPrompt) -> ConfirmationAnswer:
        self.other_cards.append(prompt)
        return ConfirmationAnswer(approved=False)

    async def call(
        self, tool: str, arguments: dict[str, Any], *, elsewhere: bool = True
    ) -> dict[str, Any]:
        """The session's own call, to this service or to another one that shares the database."""
        both = self.both
        app = both.app
        if elsewhere:
            app = create_mcp_app(
                settings=both.settings, sessionmaker=both.setup.sessions, anthropic=both.client
            )
        reply: Any = await call_mcp_tool(app, token=both.token, name=tool, arguments=arguments)
        return reply["result"]

    async def at_address(self, tool: str, arguments: dict[str, Any]) -> dict[str, Any]:
        call = CALL | {"params": {"name": tool, "arguments": arguments}}
        transport = httpx.ASGITransport(app=self.both.app)
        async with httpx.AsyncClient(transport=transport, base_url="https://app.example") as http:
            headers = {"authorization": f"Bearer {self.both.token}"}
            return (await http.post(PATH, headers=headers, json=call)).json()["result"]

    async def attach(self) -> None:
        """As a session begun before the deploy: the server is attached to it."""
        snapshot, agent = self.before
        now = self.both.setup.effective["agent"]
        await self._session(snapshot, {name: [*agent[name], *now[name]] for name in agent})

    async def _session(self, snapshot: SessionSnapshot, agent: dict[str, Any]) -> None:
        setup = self.both.setup
        setup.snapshot = snapshot
        setup.effective["agent"] |= agent
        await setup.change_mapping(effective_config=snapshot.model_dump(mode="json"))

    async def detach(self) -> None:
        """As a session begun after it: Daimon's own tools, and nothing else."""
        setup, root = self.both.setup, str(self.both.settings.mcp.public_url)
        ask = {"enabled": True, "permission_policy": {"type": "always_ask"}}
        own = {
            "type": "mcp_toolset",
            "mcp_server_name": "daimon-mcp",
            "default_config": {"enabled": True, "permission_policy": {"type": "always_allow"}},
            "configs": [{"name": "make_change"} | ask],
        }
        url = session_mcp_url(root, setup.issued.credential.grant)
        gone = {
            "receiver_vault_id": None,
            "has_declared_receiver": False,
            "declared_receivers": (),
        }
        await self._session(
            setup.snapshot.model_copy(update=gone),
            {"mcp_servers": [{"type": "url", "name": "daimon-mcp", "url": url}], "tools": [own]},
        )

    def provider(self, saved: dict[str, Any], effective: dict[str, Any]) -> Any:
        """The agent's provider: its records, this session's events, and the answers it gets."""
        router = MARouter()
        router.add("GET", r"/v1/agents", lambda *_: list_response([saved]))
        router.add("GET", AGENT_PATH, lambda *_: httpx.Response(200, json=saved))
        router.add("GET", SESSION_PATH, lambda *_: httpx.Response(200, json=effective))
        router.add("GET", r".*/events/stream", lambda *_: sse_response(self.stream))
        router.add("GET", r".*/events", lambda *_: list_response(self.history))
        vaults = r".*/vaults/([^/]+)/credentials"
        router.add("GET", vaults, lambda _, m: list_response(
            [each for each in self._credentials() if each["vault_id"] == m[1]]
        ))  # fmt: skip

        async def dispatch(request: httpx.Request) -> httpx.Response:
            if request.method == "GET":
                return router.dispatch(request)
            for item in json.loads(request.content)["events"]:
                if item["type"] == "user.tool_confirmation" and self.confirmed is not None:
                    await self.confirmed(item)
            return send_events_response([])

        return build_fake_anthropic(dispatch)

    def _credentials(self) -> list[dict[str, Any]]:
        """What the session's vaults hold: one token, for Daimon's own address and the server's."""
        claims = jwt.decode(self.both.token, options={"verify_signature": False})
        identity, root = self.both.setup.issued.credential, str(self.both.settings.mcp.public_url)
        urls = {
            "ordinary": session_mcp_url(root, identity.grant),
            "receiver": self.before[0].declared_receivers[0].local_url,
        }
        return [
            {
                "id": f"cred_{vault}",
                "type": "credential",
                "vault_id": vault,
                "display_name": "Daimon",
                "created_at": _at(1).isoformat(),
                "auth": {"type": "static_bearer", "mcp_server_url": url},
                "metadata": {
                    "daimon_chat_identity": str(identity.agent_id),
                    "daimon_chat_jti": claims["jti"],
                    "daimon_chat_session": identity.grant,
                    "daimon_session_kind": "room",
                },
            }
            for vault, url in urls.items()
        ]


@pytest.fixture
async def chat(both: Both, read_setup: Any) -> AsyncIterator[Chat]:
    """`both`, with the change listed too, and a session that has no server attached."""
    setup = read_setup
    tenant = setup.room.tenant_id
    async with setup.sessions.begin() as db:
        conn = await connections.get_connection(db, tenant_id=tenant, connection_id=both.id)
        reads = {"annotations": {"readOnlyHint": True}}
        listed = [tool | (reads if tool["name"] != "revise" else {}) for tool in LISTED]
        await review.note_listing(db, conn, listed)
    transport = DiscordTransport()
    transport.guild.id = int(GUILD)
    transport.id, transport.parent_id = int(THREAD), int(GENERAL)
    agent = {name: setup.effective["agent"][name] for name in ("mcp_servers", "tools")}
    chat = Chat(both, transport, (setup.snapshot, agent))
    await chat.detach()
    both.client = chat.provider(setup.saved, setup.effective)
    both.start()
    await chat.level("ask")
    listing = json.dumps({"jsonrpc": "2.0", "id": 1, "result": {"tools": LISTED}}).encode()

    async def answer(request: Any) -> Any:
        body = await request.json()
        if body["method"] == "tools/list":
            return _json_reply(listing)
        if chat.reply is not None:
            return await chat.reply(request)
        return _json_reply(RESULT.replace(b'"id":9', f'"id":{json.dumps(body["id"])}'.encode()))

    both.wire.replies.extend([answer] * 20)
    yield chat
    both.wire.replies.clear()


async def test_make_change_shows_the_servers_own_card_and_sends_what_was_pressed(
    chat: Chat,
) -> None:
    await chat.turn(("make_change", FIRST))
    (row,) = await chat.rows()
    assert (row.status, row.tool, row.allowed_by) == ("done", "revise", None), chat.results
    assert json.loads(row.arguments) == {"name": "First"}
    assert chat.both.sent() == ["revise"]
    assert said(chat.results) == ["done"]
    (card,) = chat.cards()
    assert "First" in card and not chat.other_cards


CHANGED = {
    "values": FIRST | {"arguments": {"name": "Second"}},
    "tool": FIRST | {"tool": "summary"},
}


@pytest.mark.parametrize("sent", CHANGED.values(), ids=CHANGED)
async def test_a_press_covers_only_the_change_on_the_card(chat: Chat, sent: dict[str, Any]) -> None:
    await chat.turn(("make_change", FIRST), sent=[("make_change", sent)])
    assert "revise" not in chat.both.sent()
    assert [row.status for row in await chat.rows()] == ["retired"]


@pytest.mark.parametrize("press", [1, None], ids=["denied", "stopped"])
async def test_nothing_is_sent_without_the_press(chat: Chat, press: int | None) -> None:
    await chat.turn(("make_change", FIRST), press=press)
    assert [d["result"] for d in chat.decisions if d["result"] == "allow"] == []
    assert chat.both.sent() == []
    assert [row.status for row in await chat.rows()] == ["denied" if press else "retired"]


@pytest.mark.parametrize("at_once", [True, False], ids=["at-once", "again"])
async def test_the_same_change_twice_is_sent_once(chat: Chat, at_once: bool) -> None:
    twice = [("make_change", FIRST)] * 2
    if at_once:
        await chat.turn(twice[0], sent=twice, at_once=True)
    else:
        await chat.turn(*twice)
    assert chat.both.sent() == ["revise"]
    assert len(chat.cards()) == 1
    assert [row.status for row in await chat.rows()] == ["done"]


@pytest.mark.parametrize("level", ["none", "stopped"])
async def test_a_tool_or_space_closed_after_the_press_sends_nothing(chat: Chat, level: str) -> None:
    async def close() -> None:
        await (chat.level("none") if level == "none" else _north(chat.both, mcp_servers=[]))

    await chat.turn(("make_change", FIRST), after_press=close)
    assert chat.both.sent() == []
    (answer,) = chat.results
    why = "An admin gave this tool no access." if level == "none" else ASK_FIRST
    assert answer["isError"] and answer["content"][0]["text"].startswith(why)


async def test_a_lost_answer_is_said_and_never_sent_again(chat: Chat) -> None:
    chat.reply = _broken
    await chat.turn(("make_change", FIRST), ("make_change", FIRST))
    assert chat.both.sent() == ["revise"]
    assert [row.status for row in await chat.rows()] == ["unconfirmed"]
    assert len(chat.cards()) == 1


async def test_a_tool_that_asks_first_never_runs_without_make_change(chat: Chat) -> None:
    answer = await chat.both.daimon("use_tool", **FIRST)
    assert answer["isError"] and "make_change" in answer["content"][0]["text"]
    assert chat.both.sent() == [] and await chat.rows() == []


async def test_full_access_runs_with_no_card_and_a_proof_of_the_rule(chat: Chat) -> None:
    await chat.level("full")
    first, second = await asyncio.gather(*(chat.call("use_tool", FIRST) for _ in range(2)))
    assert chat.both.sent() == ["revise"]
    (row,) = await chat.rows()
    assert (row.status, row.allowed_by, row.card.message_ids) == ("done", "rule", ())
    assert sorted(bool(answer.get("isError")) for answer in (first, second)) == [False, True]
    again = await chat.both.daimon("use_tool", **FIRST)
    assert again["isError"] and chat.both.sent() == []
    other = await chat.both.daimon("use_tool", **FIRST | {"arguments": {"name": "Second"}})
    assert not other["isError"] and chat.both.sent() == ["revise"]


async def test_the_address_and_the_connection_ask_the_same_and_send_once(chat: Chat) -> None:
    """A session that began before the deploy has both."""
    first, second = FIRST["arguments"], {"name": "Second"}
    await chat.attach()
    await chat.turn(("make_change", FIRST), ("revise", first), ("revise", second))
    assert chat.both.sent() == ["revise"] * 2
    new, old = chat.cards()
    assert old == new.replace("First", "Second")
    (done, again) = chat.results
    assert done["content"] == again["content"]
    await chat.turn(("revise", first), ("make_change", FIRST))
    assert chat.both.sent() == ["revise"], "one turn makes one change once"
    assert chat.decisions[-1]["deny_message"] == WRITE_ALREADY_DONE


async def test_what_needs_a_person_asks_at_full_access_too(chat: Chat) -> None:
    (door,) = chat.both.settings.mcp_identity.doors
    tools = [
        (name, "needs_a_person" if name == "revise" else kind) for name, kind in door.door.tools
    ]
    await _declared(chat.both, door=door.door.model_dump(mode="json") | {"tools": tools})
    await chat.level("full")
    assert (await chat.both.daimon("use_tool", **FIRST))["isError"]
    assert chat.both.sent() == [] and await chat.rows() == []
    await chat.turn(("make_change", FIRST))
    assert chat.both.sent() == ["revise"] and len(chat.cards()) == 1
