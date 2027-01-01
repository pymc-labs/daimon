"""A run uses a connection that whoever it runs as has, as it uses a server in the agent's
definition, and only as the connection itself allows: a pause, a tool that is off, a missing
yes and the call record hold there too."""

from __future__ import annotations

import json
import uuid
from dataclasses import replace
from datetime import datetime, timedelta
from typing import Any

import pytest
from daimon.core.authz import Subject
from daimon.core.stores import (
    agent_tool_rules,
    connection_approvals,
    connection_moves,
    workflow_proposals,
    workflows,
)
from daimon.core.stores.accounts import get_account
from daimon.core.stores.tenants import get_tenant
from daimon.core.tool_safety import DAIMON_SERVER_NAME, ToolCall, ToolSafetyPolicy
from daimon.core.turn.approvals import unattended_decider
from daimon.core.turn.posture import PolicyApproval, ToolConfirmationResult
from daimon.core.workflows import engine, runs, service
from daimon.core.workflows.access import Who
from daimon.core.workflows.action_step import ActionStepExecutor, send_approved
from daimon.core.workflows.agent_step import LISTED_ONLY, AgentStepExecutor, proposer, work_decider
from daimon.core.workflows.polls import PollFailed
from daimon.core.workflows.tool_client import McpPollClient, McpToolClient
from daimon.testing.connection_server import run_asks
from daimon.testing.factories import make_account, make_platform_principal
from daimon.testing.ma_models import ma_agent
from daimon.testing.shared_connections import (
    FakeServer,
    PeopleServer,
    SharedConnection,
    moved_row,
    share_connection,
    share_people_server,
    tool,
)
from daimon.testing.workflows import NOW, World, make_world
from mux.testing.drivers.anthropic.ma import FakeMAState, build_fake_anthropic, make_fake_ma_handler
from sqlalchemy import event
from sqlalchemy.exc import OperationalError
from sqlalchemy.ext.asyncio import AsyncSession

from .test_agent_step import Lane, completes

AGENT = "agent_01Helper"
TOOLS = [tool("search", reads=True, q="string"), tool("post", reads=False, text="string")]


def _action(tool_id: str, args: dict[str, Any]) -> dict[str, Any]:
    return {"a": {"kind": "action", "tool": tool_id, "args": args}}


async def _scene(
    db_session: AsyncSession, nodes: dict[str, Any], *, offers: Any = TOOLS, **shared: Any
) -> tuple[World, SharedConnection, McpToolClient]:
    """A flow whose agent has nothing in its definition and Docs as a connection everyone has."""
    world = await make_world(db_session, nodes, next(iter(nodes)))
    await world.grant_all()
    async with world.sm.begin() as session:
        tenant = await get_tenant(session, world.tenant_id)
        await make_platform_principal(
            session, platform="discord", external_id="u1", tenant=tenant,
            account=await get_account(session, world.owner),
        )  # fmt: skip
    docs = await share_connection(
        world.sm,
        world.settings,
        tenant_id=world.tenant_id,
        server=FakeServer(offers),
        **shared,
    )
    state = FakeMAState()
    agent = ma_agent(id=AGENT, name="helper", tenant_id=world.tenant_id)
    state.agents[AGENT] = agent.model_dump(mode="json")

    async def targets(_: runs.StepWork) -> tuple[str, str]:
        return AGENT, "env"

    client = build_fake_anthropic(make_fake_ma_handler(state))
    return world, docs, McpToolClient(client, world.sm, world.settings, targets, docs.deps)


async def _act(world: World, tools: McpToolClient) -> dict[str, Any]:
    """Run the flow's Action with the real executor; the step as it ended."""
    run = await world.run()
    claimed = await world.claim(run.id, "a")
    action = ActionStepExecutor(world.sm, world.settings, tools, clock=lambda: NOW)
    executors: dict[str, runs.StepExecutor] = {"action": action}
    await runs.execute(world.sm, world.settings, executors, claimed, clock=lambda: NOW)
    return (await world.steps(run.id))["a"].model_dump()


async def test_an_action_calls_a_connection_of_its_person_and_it_is_recorded(
    db_session: AsyncSession,
) -> None:
    world, docs, tools = await _scene(
        db_session, _action("docs/post", {"text": "hi"}), changes="full"
    )

    step = await _act(world, tools)

    assert step["status"] == "succeeded", step
    assert step["output"]["result"] == "found it", "the answer reads as an attached server's does"
    assert docs.server.calls == [("post", {"text": "hi"})]
    assert docs.server.keys == {"Bearer shared-key"}, "with the connection's own key"
    assert await docs.records() == [("docs/post", "ran")]


async def test_an_action_whose_connections_could_not_be_read_is_tried_again(
    db_session: AsyncSession,
) -> None:
    """Nothing was sent the first time, so a change may be tried again too."""
    node = _action("docs/post", {"text": "hi"})["a"] | {"retry": {"attempts": 2}}
    world, docs, tools = await _scene(db_session, {"a": node}, changes="full")
    run, busy = await world.run(), [True]

    def refuse(_conn: Any, _cursor: Any, statement: str, *_: object) -> None:
        if "connection_moves.agent_id = " in statement and busy:
            busy.clear()
            raise OperationalError(statement, None, Exception("busy"))

    async def act(now: datetime) -> tuple[str, int]:
        action = ActionStepExecutor(world.sm, world.settings, tools, clock=lambda: now)
        claimed = await world.claim(run.id, "a", now)
        await runs.execute(world.sm, world.settings, {"action": action}, claimed, clock=lambda: now)
        return (await world.steps(run.id))["a"].status, len(docs.server.calls)

    connection = world.sm.kw["bind"].sync_connection
    event.listen(connection, "before_cursor_execute", refuse)
    try:
        assert await act(NOW) == ("ready", 0)
        assert busy == [], "the look-up failed"
        assert await act(NOW + timedelta(minutes=5)) == ("succeeded", 1)
    finally:
        event.remove(connection, "before_cursor_execute", refuse)


@pytest.mark.parametrize("rule", [None, "deny"])
async def test_an_action_goes_on_under_the_name_the_agent_had_for_the_server(
    db_session: AsyncSession, rule: Any
) -> None:
    """The step still says `papers`, and a rule for that name still counts."""
    world, docs, tools = await _scene(
        db_session, _action("papers/post", {"text": "hi"}), changes="full"
    )
    async with world.sm.begin() as session:
        await connection_moves.save(
            session,
            moved_row(
                tenant_id=world.tenant_id,
                agent_id=AGENT,
                agent_name="helper",
                name="papers",
                connection_id=docs.conn.id,
            ),
        )
    if rule is not None:
        await _rule(world, docs, "papers/post", rule)

    step = await _act(world, tools)

    assert step["status"] == ("succeeded" if rule is None else "failed"), step
    assert docs.server.calls == ([("post", {"text": "hi"})] if rule is None else [])


@pytest.mark.parametrize(
    ("level", "reason", "says"),
    [(None, "paused", "is paused"), ("none", "tool_off", "admin")],
)
async def test_an_action_is_refused_as_the_connection_refuses_and_nothing_goes_out(
    db_session: AsyncSession, level: Any, reason: str, says: str
) -> None:
    world, docs, tools = await _scene(
        db_session, _action("docs/post", {"text": "hi"}), changes="full"
    )
    await (docs.pause() if level is None else docs.set_level("post", level))

    step = await _act(world, tools)

    assert step["status"] == "failed" and says in step["error_message"], step
    assert docs.server.calls == []
    assert await docs.records() == [("docs/post", reason)]


async def test_a_run_asks_whoever_it_runs_for_once_and_goes_on_after_their_yes(
    db_session: AsyncSession,
) -> None:
    """Publishing is no yes, and neither is the grant for the tool."""
    world, docs, tools = await _scene(
        db_session, _action("docs/search", {"q": "x"}), preapproved=False
    )

    async def asked() -> list[tuple[uuid.UUID | None, str]]:
        async with world.sm() as session:
            rows = await run_asks(session, kind="workflow", place_id=str(world.workflow_id))
        return [(row.account_id, row.state) for row in rows]

    for _ in range(2):
        step = await _act(world, tools)
        assert step["status"] == "failed" and docs.server.calls == [], step
        assert await asked() == [(world.owner, "pending")]
    async with world.sm.begin() as session:
        await connection_approvals.approve(
            session, tenant_id=world.tenant_id, account_id=world.owner, connection_id=docs.conn.id
        )
    assert (await _act(world, tools))["status"] == "succeeded"
    assert await asked() == [(world.owner, "allowed")]


@pytest.mark.parametrize("rule", [None, "ask"])
async def test_an_action_an_admin_granted_writes_where_its_tool_asks_first(
    db_session: AsyncSession, rule: Any
) -> None:
    """The grant to publish it is the yes; a rule that asks about the tool still stops it."""
    world, docs, tools = await _scene(
        db_session, _action("docs/post", {"text": "hi"}), changes="ask"
    )
    if rule is not None:
        await _rule(world, docs, "docs/post", rule)

    step = await _act(world, tools)

    assert step["status"] == ("succeeded" if rule is None else "failed"), step
    assert docs.server.calls == ([("post", {"text": "hi"})] if rule is None else [])


async def test_a_change_that_reads_by_its_name_got_no_grant_and_is_refused(
    db_session: AsyncSession,
) -> None:
    """Publishing asked no admin about `get_draft`, so nobody said it may run alone."""
    offers = [tool("get_draft", reads=False)]
    world, docs, tools = await _scene(
        db_session, _action("docs/get_draft", {}), offers=offers, changes="ask"
    )

    step = await _act(world, tools)

    assert step["status"] == "failed", step
    assert "An admin can give this tool full access." in step["error_message"]
    assert docs.server.calls == []


async def _rule(world: World, docs: SharedConnection, key: str, rule: Any) -> None:
    async with world.sm.begin() as session:
        await agent_tool_rules.set_rule(
            session, tenant_id=world.tenant_id, agent_id=AGENT, agent_name="helper", tool_key=key,
            server_url=docs.conn.url, rule=rule, set_by="admin", actor=Subject(is_admin=True),
        )  # fmt: skip


@pytest.mark.parametrize("key", ["docs/post", "docs/*"])
async def test_an_agent_s_rule_stops_an_action_with_the_switches_off(
    db_session: AsyncSession, key: str
) -> None:
    world, docs, tools = await _scene(
        db_session, _action("docs/post", {"text": "hi"}), changes="full"
    )
    assert not world.settings.tool_safety.agent_rules, "the switch is off"
    await _rule(world, docs, key, "deny")

    step = await _act(world, tools)

    assert step["status"] == "failed", step
    assert docs.server.calls == [], "nothing goes out"


async def test_an_action_whose_change_got_no_answer_is_never_run_again(
    db_session: AsyncSession,
) -> None:
    world, docs, tools = await _scene(
        db_session, _action("docs/post", {"text": "hi"}), changes="full"
    )
    docs.server.drops = True

    step = await _act(world, tools)

    assert step["status"] == "unknown" and "may have happened" in step["error_message"], step


@pytest.mark.parametrize("url", ["address", "definition"])
async def test_an_approved_proposal_goes_to_the_connection(
    db_session: AsyncSession, url: str
) -> None:
    """Also one approved while the server was still in the agent's definition."""
    nodes = {"a": {"kind": "agent", "agent": "helper", "instructions": "Go", "writes": "propose"}}
    world, docs, tools = await _scene(db_session, nodes)
    run = await world.run()

    async def propose_and_send(work: runs.StepWork) -> engine.Outcome:
        address = docs.conn.url if url == "definition" else await tools.server_url(work, "docs")
        assert address is not None, "the agent has it"
        async with world.sm.begin() as session:
            added = await workflow_proposals.add_proposal(
                session, tenant_id=world.tenant_id, step_id=work.step.id, server_url=address,
                tool="docs/post", arguments={"text": "hi"}, reason=None,
            )  # fmt: skip
            assert added is not None
            await workflow_proposals.decide_proposals(
                session, work.step.id, approved=[added[1].id], by=world.owner, now=NOW
            )
        sent = await send_approved(world.sm, world.settings, tools, work, NOW)
        assert sent == (1, 0, 0), "a person's approval is the one the connection asks for"
        return engine.Succeeded()

    executors: dict[str, runs.StepExecutor] = {"agent": propose_and_send}
    claimed = await world.claim(run.id, "a")
    await runs.execute(world.sm, world.settings, executors, claimed, clock=lambda: NOW)

    assert docs.server.calls == [("post", {"text": "hi"})]
    assert await docs.records() == [("docs/post", "ran")]


async def test_a_poll_reads_through_a_connection_until_it_is_paused(
    db_session: AsyncSession, monkeypatch: pytest.MonkeyPatch
) -> None:
    entry = {"tool": "search", "credential": "agent", "returns_chat": False}
    listed = [entry | {"server": "https://docs.example.com/mcp"}]
    monkeypatch.setenv("DAIMON_WATCHES__POLLABLE_TOOLS", json.dumps(listed))
    world, docs, tools = await _scene(db_session, _action("docs/search", {"q": "x"}))

    async def agent_id(_: uuid.UUID, __: str) -> str:
        return AGENT

    polls = McpPollClient(tools.client, world.sm, world.settings, agent_id, docs.deps)

    who = {"workflow_id": world.workflow_id, "person": world.owner}
    polled = await polls.read(world.tenant_id, "helper", "docs/search", {"q": "x"}, **who)

    assert polled.result == "found it" and polled.digest, "with the digest of what it read"
    await docs.pause()
    with pytest.raises(PollFailed, match="paused"):
        await polls.read(world.tenant_id, "helper", "docs/search", {"q": "x"}, **who)
    assert docs.server.calls == [("search", {"q": "x"})]


def _use(tool_name: str, *, via: str = "use_tool", **arguments: str) -> ToolCall:
    sent = {"connection": "Docs", "tool": tool_name, "arguments": arguments}
    return ToolCall(tool_use_id="t1", server_name=DAIMON_SERVER_NAME, tool_name=via, input=sent)


async def _decide(
    world: World,
    tools: McpToolClient,
    *calls_: ToolCall,
) -> tuple[list[ToolConfirmationResult], list[workflow_proposals.Proposal]]:
    """What the running step's decider says of each call, as its Managed Agents session asks it."""
    run = await world.run()
    said: list[ToolConfirmationResult] = []

    async def executor(work: runs.StepWork) -> engine.Outcome:
        async def agent_id() -> str:
            return AGENT

        async def url_of(call: ToolCall) -> str | None:
            return await tools.server_url(work, call.server_name or "")

        propose = proposer(world.sm, work, url_of)
        policy, wrap = await work_decider(
            world.sm, world.settings, work, work.step.id, propose, agent_id, calls=tools.connections
        )
        base = unattended_decider(policy, trusted_servers=frozenset({DAIMON_SERVER_NAME}))
        decider = wrap(PolicyApproval(decide=base))
        said.extend([await decider.decide(call) for call in calls_])
        return engine.Succeeded()

    claimed = await world.claim(run.id, "a")
    executors: dict[str, runs.StepExecutor] = {"agent": executor}
    await runs.execute(world.sm, world.settings, executors, claimed, clock=lambda: NOW)
    async with world.sm() as session:
        return said, await workflow_proposals.proposals_of(session, claimed.step.id)


def _step(**fields: Any) -> dict[str, Any]:
    return {"a": {"kind": "agent", "agent": "helper", "instructions": "Go"} | fields}


async def test_a_steps_tool_list_is_checked_on_the_tool_behind_use_tool(
    db_session: AsyncSession,
) -> None:
    nodes = _step(tools=["docs/search"], writes="allow")
    world, _, tools = await _scene(db_session, nodes, changes="full")
    skill = ToolCall(
        tool_use_id="t1",
        server_name=DAIMON_SERVER_NAME,
        tool_name="read_skill",
        input={"connection": "Docs", "skill": "notes"},
    )
    overview = skill.model_copy(update={"tool_name": "what_can_i_use", "input": {}})

    said, _ = await _decide(
        world, tools, _use("search", q="x"), _use("post", text="hi"), skill,
        skill.model_copy(update={"tool_name": "read_knowledge"}), overview,
    )  # fmt: skip

    assert [result.allow for result in said] == [True, False, False, False, True], said
    assert all(LISTED_ONLY in str(result.deny_message) for result in said[1:4]), said


@pytest.mark.parametrize(
    ("listed", "told"), [("inherit", True), (["docs/search"], True), (["other/search"], False)]
)
async def test_a_step_is_told_of_the_connections_its_tools_reach(
    db_session: AsyncSession, listed: Any, told: bool
) -> None:
    nodes = {"a": {"kind": "agent", "agent": "helper", "instructions": "Go", "tools": listed}}
    world, _, tools = await _scene(db_session, nodes)
    lane = Lane(world, [completes(None)])
    claimed = await world.claim((await world.run()).id, "a")
    agent = AgentStepExecutor(
        world.sm, world.settings, lane, targets=tools.targets, clock=lambda: NOW
    )
    executors: dict[str, runs.StepExecutor] = {"agent": agent}

    await runs.execute(world.sm, world.settings, executors, claimed, clock=lambda: NOW)

    [message] = lane.messages
    assert message.startswith("<connections>\nYou have docs: use_tool.") is told, message


async def test_a_listed_tool_of_a_paused_connection_is_refused(db_session: AsyncSession) -> None:
    world, docs, tools = await _scene(db_session, _step(tools=["docs/search"]))
    await docs.pause()

    (said,), _ = await _decide(world, tools, _use("search", q="x"))

    assert not said.allow and "is paused" in str(said.deny_message), said


@pytest.mark.parametrize(
    ("writes", "listed", "runs"),
    [
        ({"docs/post": "allow"}, (), True),
        (None, ("*",), False),
        ("policy", ("*",), True),
        ("policy", (), False),
    ],
)
async def test_a_step_changes_what_asks_first_only_where_it_was_let(
    db_session: AsyncSession, writes: Any, listed: tuple[str, ...], runs: bool
) -> None:
    """By an admin's grant for the tool, or by the operator's list where the step follows it."""
    world, _, tools = await _scene(db_session, _step(writes=writes), changes="ask")
    safety = ToolSafetyPolicy(enabled=True, unattended_writes=listed)
    world = replace(world, settings=world.settings.model_copy(update={"tool_safety": safety}))

    (said,), _ = await _decide(world, tools, _use("post", text="hi"))

    assert said.allow is runs, said


async def test_a_change_through_a_connection_is_proposed_as_that_tool(
    db_session: AsyncSession,
) -> None:
    world, docs, tools = await _scene(db_session, _step(writes="propose"))

    (said,), proposals = await _decide(world, tools, _use("post", text="hi"))

    assert not said.allow, "it waits for the step's reviewers"
    assert [(p.tool, p.server_url, p.arguments) for p in proposals] == [
        ("docs/post", f"connection:{docs.conn.id}", {"text": "hi"})
    ]


@pytest.mark.parametrize(
    ("tool_id", "args", "codes"),
    [
        ("docs/search", {"q": "x"}, []),
        ("docs/search", {"q": 1}, ["bad_args"]),
        ("docs/missing", {}, ["unknown_tool"]),
    ],
)
async def test_publishing_checks_an_action_against_the_tools_it_can_use(
    db_session: AsyncSession, tool_id: str, args: dict[str, Any], codes: list[str]
) -> None:
    nodes = _action(tool_id, args)
    nodes["a"]["next"] = "f"
    world, docs, _ = await _scene(db_session, nodes | {"f": {"kind": "finish"}})

    async def agents() -> list[Any]:
        return [ma_agent(id=AGENT, name="helper", tenant_id=world.tenant_id)]

    env = service.Env(
        world.sm, world.settings, Who(world.tenant_id, world.owner), NOW, agents=agents
    )
    async with world.sm() as session:
        flow = await workflows.get_workflow(
            session, tenant_id=world.tenant_id, workflow_id=world.workflow_id
        )
    assert flow is not None

    document = dict(flow.draft_spec) | {"defaults": {"agent": "helper"}}
    checked = await service.publish_checks(env, flow, document, probe=True)

    found = [p.code for p in checked.errors if p.node == "a"]
    assert found == codes, checked.errors
    assert docs.server.calls == [], "nothing is sent to check it"


async def _of_people(
    db_session: AsyncSession, nodes: dict[str, Any], **only: str
) -> tuple[World, SharedConnection, McpToolClient, uuid.UUID]:
    """The flow of `_scene` with a signed server that answers per person instead: the owner is
    `u1` to it, and there is another member, `u2`."""
    world, _, tools = await _scene(db_session, nodes)
    async with world.sm.begin() as session:
        tenant = await get_tenant(session, world.tenant_id)
        other = await make_account(session, tenant=tenant)
        await make_platform_principal(
            session, platform="discord", external_id="u2", tenant=tenant, account=other
        )
    server = PeopleServer(TOOLS, only=only)
    records = await share_people_server(
        world.sm, world.settings, tenant_id=world.tenant_id, server=server
    )
    world = replace(world, settings=records.deps.settings)
    tools = McpToolClient(tools.client, world.sm, world.settings, tools.targets, records.deps)
    return world, records, tools, other.id


@pytest.mark.parametrize(
    ("caller", "publisher", "only", "down", "codes"),
    [
        ("owner", "owner", "u1", False, []),
        ("other", "other", "u1", False, ["unknown_tool"]),
        ("other", "other", "u1", True, []),
        ("other", "owner", "u2", False, []),
    ],
    ids=["listed for them", "not listed for them", "no answer", "published by somebody else"],
)
async def test_publishing_tells_nobody_what_a_server_lists_for_another(
    db_session: AsyncSession, caller: str, publisher: str, only: str, down: bool, codes: list[str]
) -> None:
    """Where the caller may not read it, the step says so when it runs."""
    nodes = _action("records/search", {"q": "x"})
    nodes["a"]["next"] = "f"
    flow_nodes = nodes | {"f": {"kind": "finish"}}
    world, records, _, other = await _of_people(db_session, flow_nodes, search=only)
    who = {"owner": world.owner, "other": other}
    assert isinstance(records.server, PeopleServer)
    records.server.down = down

    async def agents() -> list[Any]:
        return [ma_agent(id=AGENT, name="helper", tenant_id=world.tenant_id)]

    env = service.Env(
        world.sm, world.settings, Who(world.tenant_id, who[caller]), NOW, agents=agents,
        connections=records.deps,
    )  # fmt: skip
    async with world.sm() as session:
        flow = await workflows.get_workflow(
            session, tenant_id=world.tenant_id, workflow_id=world.workflow_id
        )
    assert flow is not None

    document = dict(flow.draft_spec) | {"defaults": {"agent": "helper"}}
    checked = await service.publish_checks(
        env, flow, document, probe=True, publisher=who[publisher]
    )

    assert [p.code for p in checked.errors if p.node == "a"] == codes, checked.errors


@pytest.mark.parametrize(
    ("only", "ruled", "codes"),
    [
        ("u2", False, ["unknown_tool"]),
        ("u2", True, ["unknown_tool"]),
        ("u1", True, ["agent_rule"]),
    ],
)
async def test_a_step_that_names_a_tool_not_listed_for_them_learns_of_no_rule_on_it(
    db_session: AsyncSession, only: str, ruled: bool, codes: list[str]
) -> None:
    nodes = _step(tools=["records/search"], next="f") | {"f": {"kind": "finish"}}
    world, records, _, _ = await _of_people(db_session, nodes, search=only)
    if ruled:
        async with world.sm.begin() as session:
            await agent_tool_rules.set_rule(
                session, tenant_id=world.tenant_id, agent_id=AGENT, agent_name="helper",
                tool_key="records/search", channel_id=None, server_url=records.conn.url,
                rule="deny", set_by="admin", actor=Subject(is_admin=True),
            )  # fmt: skip

    async def agents() -> list[Any]:
        return [ma_agent(id=AGENT, name="helper", tenant_id=world.tenant_id)]

    who = Who(world.tenant_id, world.owner)
    env = service.Env(world.sm, world.settings, who, NOW, agents=agents, connections=records.deps)
    draft = await service.get_draft(env, world.workflow_id)
    found = await service.validate(env, world.workflow_id, draft.spec)

    assert [p.code for p in (*found.errors, *found.warnings) if p.node == "a"] == codes


@pytest.mark.parametrize(("only", "runs_"), [("u1", True), ("u2", False)])
async def test_a_step_runs_what_the_server_lists_for_its_person_and_signs_its_workflow(
    db_session: AsyncSession, only: str, runs_: bool
) -> None:
    nodes = _step(tools=["records/search"])
    world, records, tools, _ = await _of_people(db_session, nodes, search=only)
    use = _use("search", q="x")
    use = use.model_copy(update={"input": use.input | {"connection": "records"}})

    (said,), _ = await _decide(world, tools, use)

    assert said.allow is runs_, said
    assert isinstance(records.server, PeopleServer)
    assert records.server.workflows == {str(world.workflow_id)}, "no call passes for a private chat"


async def test_a_step_runs_once_the_server_that_failed_a_listing_is_back(
    db_session: AsyncSession,
) -> None:
    """Its first call failed on the listing, and the next does not find that remembered."""
    world, records, tools, _ = await _of_people(db_session, _step(tools=["records/search"]))
    assert isinstance(records.server, PeopleServer)
    use = _use("search", q="x")
    use = use.model_copy(update={"input": use.input | {"connection": "records"}})

    records.server.down = True
    (refused,), _ = await _decide(world, tools, use)
    records.server.down = False
    (said,), _ = await _decide(world, tools, use)

    assert not refused.allow and said.allow, (refused, said)
