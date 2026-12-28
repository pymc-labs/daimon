"""Waits against the database: approvals, timers, event waits, inbox decisions and the one
decision path."""

from __future__ import annotations

import ast
import uuid
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any

import pytest
from daimon.core._models import Account
from daimon.core.stores import (
    workflow_deliveries,
    workflow_proposals,
    workflow_run_events,
    workflow_runs,
    workflow_waits,
    workflows,
)
from daimon.core.stores import workflow_publish_requests as publish_requests
from daimon.core.stores.tenants import get_tenant
from daimon.core.workflows import engine, inbox, runs, service, waits
from daimon.core.workflows.access import Who
from daimon.core.workflows.service import Env
from daimon.core.workflows.spec import ApprovalNode, parse_spec
from daimon.testing.factories import make_platform_principal
from daimon.testing.workflows import NOW, World, make_world
from pydantic import JsonValue
from sqlalchemy.ext.asyncio import AsyncSession

FINISH: dict[str, Any] = {"f": {"kind": "finish", "output": "${{ steps.ok.output }}"}}


async def _person(db_session: AsyncSession, world: World) -> uuid.UUID:
    account = Account(tenant_id=world.tenant_id)
    db_session.add(account)
    await db_session.commit()
    return account.id


def _who(world: World, account_id: uuid.UUID) -> Who:
    return Who(tenant_id=world.tenant_id, account_id=account_id)


async def _park(world: World, run_id: uuid.UUID, key: str, now: datetime = NOW) -> uuid.UUID:
    """Execute the step with the wait executors; returns the wait it opened."""
    claimed = await world.claim(run_id, key, now)
    executors = {
        "approval": waits.ApprovalExecutor(world.sm, clock=lambda: now),
        "wait": waits.WaitExecutor(clock=lambda: now),
    }
    await runs.execute(world.sm, world.settings, executors, claimed, clock=lambda: now)
    step = (await world.steps(run_id))[key]
    assert step.status == "waiting", f"{key} waits: {step}"
    async with world.sm() as s:
        return (await workflow_waits.waits_of_step(s, step.id))[-1].id


async def _decide(
    world: World,
    who: uuid.UUID,
    wait_id: uuid.UUID,
    route: str,
    **kw: Any,
) -> waits.Decided:
    answer = waits.Answer(route=route, comment=kw.pop("comment", None), values=kw.pop("values", {}))
    return await waits.decide_wait(
        world.sm, world.settings, _who(world, who), wait_id, answer, via="web", now=NOW, **kw
    )


async def test_n_of_m_counts_distinct_people_and_refuses_self_approval(
    db_session: AsyncSession,
) -> None:
    nodes = {
        "ok": {"kind": "approval", "approvers": ["editors"], "min_approvals": 2, "next": "f"},
        **FINISH,
    }
    world = await make_world(db_session, nodes, "ok")
    a, b = await _person(db_session, world), await _person(db_session, world)
    async with world.sm.begin() as s:
        for editor in (a, b):
            await workflows.set_access(
                s,
                tenant_id=world.tenant_id,
                workflow_id=world.workflow_id,
                role="editor",
                granted_by=world.owner,
                account_id=editor,
            )
    run = await world.run(triggered_by={"kind": "person", "account_id": str(world.owner)})
    wait_id = await _park(world, run.id, "ok")

    with pytest.raises(waits.NotYours, match="someone else must approve"):
        await _decide(world, world.owner, wait_id, "approve")
    assert (await _decide(world, a, wait_id, "approve", idempotency_key="k1")).status == "counted"
    again = await _decide(world, a, wait_id, "approve", idempotency_key="k2")
    assert again.status == "duplicate", "one person counts once"
    assert (await _decide(world, b, wait_id, "approve")).status == "decided"

    done = await world.get(run.id)
    output = (await world.steps(run.id))["f"].output
    assert done.status == "succeeded" and isinstance(output, dict), f"the run goes on: {done}"
    assert (output["route"], output["by"], output["via"]) == ("approve", str(b), "web"), output
    with pytest.raises(waits.WaitGone):
        await _decide(world, a, wait_id, "reject", comment="late")
    types = await world.verified(run.id)
    assert types.count("wait.opened") == 1 and types.count("wait.decided") == 1, types


async def test_reject_says_why_and_fails_without_a_reject_route(db_session: AsyncSession) -> None:
    world = await make_world(db_session, {"ok": {"kind": "approval", "next": "f"}, **FINISH}, "ok")
    starter = await _person(db_session, world)
    run = await world.run(triggered_by={"kind": "person", "account_id": str(starter)})
    wait_id = await _park(world, run.id, "ok")
    with pytest.raises(waits.NotYours):
        await _decide(world, starter, wait_id, "approve")  # only the owner is named
    with pytest.raises(waits.BadAnswer, match="Add a comment"):
        await _decide(world, world.owner, wait_id, "reject")
    await _decide(world, world.owner, wait_id, "reject", comment="Not now")
    failed = await world.get(run.id)
    assert (failed.status, failed.failure_message) == ("failed", "Rejected"), failed


async def test_a_comment_reaches_the_step_only_from_the_owner_or_an_editor(
    db_session: AsyncSession,
) -> None:
    """Another person's comment is outside input: it never steers the step's later writes."""
    world = await make_world(db_session, {"ok": {"kind": "approval", "next": "f"}, **FINISH}, "ok")
    other = await _person(db_session, world)
    run = await world.run()
    wait_id = await _park(world, run.id, "ok")
    async with world.sm() as s:
        wait = await workflow_waits.get_wait(s, wait_id, tenant_id=world.tenant_id)
        assert wait is not None
        got = [
            await waits.trusted_comment(
                s, wait.model_copy(update={"comment": "Go", "decided_by_account_id": by}), run
            )
            for by in (world.owner, other)
        ]
    assert got == ["Go", None], "only the owner's or an editor's comment reaches the step"


async def test_text_answers_become_the_output(db_session: AsyncSession) -> None:
    nodes = {"ok": {"kind": "approval", "answer": "text", "next": "f"}, **FINISH}
    world = await make_world(db_session, nodes, "ok")
    run = await world.run()
    wait_id = await _park(world, run.id, "ok")
    with pytest.raises(waits.BadAnswer):
        await _decide(world, world.owner, wait_id, "answer", values={"text": " "})
    await _decide(
        world, world.owner, wait_id, "answer", values={"text": "Ship it", "note": "Today"}
    )
    output = (await world.steps(run.id))["f"].output
    assert isinstance(output, dict) and output["text"] == "Ship it\n\nNote: Today", output
    async with world.sm() as s:
        wait = await workflow_waits.get_wait(s, wait_id)
    assert wait is not None and wait.answer_text == output["text"], "the text stays on the wait"


async def test_an_approval_form_edits_the_draft_before_approving(db_session: AsyncSession) -> None:
    form = {"body": {"type": "string", "default": "Draft"}}
    nodes = {"ok": {"kind": "approval", "form": form, "next": "f"}, **FINISH}
    world = await make_world(db_session, nodes, "ok")
    run = await world.run()
    wait_id = await _park(world, run.id, "ok")
    await _decide(world, world.owner, wait_id, "approve", values={"body": "Edited"})
    output = (await world.steps(run.id))["f"].output
    assert isinstance(output, dict) and output["body"] == "Edited", output


async def test_a_chat_form_answer_takes_the_forms_number_and_yes_no_types(
    db_session: AsyncSession,
) -> None:
    form = {"n": {"type": "integer"}, "x": {"type": "number"}, "ok": {"type": "boolean"}}
    nodes = {"ok": {"kind": "approval", "answer": "form", "form": form, "next": "f"}, **FINISH}
    world = await make_world(db_session, nodes, "ok")
    run = await world.run()
    wait_id = await _park(world, run.id, "ok")
    fine = {"n": "1", "x": "1", "ok": "no"}
    for bad, reason in [
        ({"n": "2.5"}, "whole number"),
        ({"x": "lots"}, "a number"),
        ({"ok": "maybe"}, "yes or no"),
    ]:
        with pytest.raises(waits.BadAnswer, match=reason):
            await _decide(world, world.owner, wait_id, "answer", values=fine | bad)
    await _decide(
        world,
        world.owner,
        wait_id,
        "answer",
        values={"n": " 9007199254740993 ", "x": "0.5", "ok": "Yes"},
    )
    output = (await world.steps(run.id))["f"].output
    assert isinstance(output, dict), output
    assert (output["n"], output["x"], output["ok"]) == (2**53 + 1, 0.5, True), (
        f"a whole number stays exact: {output}"
    )


async def test_timers_arrive_and_approvals_time_out_to_their_route(
    db_session: AsyncSession,
) -> None:
    nodes = {
        "pause": {"kind": "wait", "for": "10m", "next": "ok"},
        "ok": {
            "kind": "approval",
            "timeout": {"after": "1h", "route": "late"},
            "routes": {"approve": "f", "late": "f"},
        },
        **FINISH,
    }
    world = await make_world(db_session, nodes, "pause")
    run = await world.run()
    await _park(world, run.id, "pause")
    later = NOW + timedelta(minutes=10)
    async with world.sm() as s:
        due = await workflow_runs.due_waits(s, kind="timer", now=later, limit=10)
    assert len(due) == 1, "the timer is due"
    await waits.on_due(world.sm, world.settings, due[0], now=later)
    assert (await world.steps(run.id))["pause"].status == "succeeded", "the timer arrived"

    await _park(world, run.id, "ok", later)
    expired = later + timedelta(hours=1)
    async with world.sm() as s:
        due = await workflow_runs.due_waits(s, kind="approval", now=expired, limit=10)
    await waits.on_due(world.sm, world.settings, due[0], now=expired)
    done = await world.get(run.id)
    assert done.status == "succeeded" and "wait.timed_out" in await world.verified(run.id), done


async def test_an_event_wait_takes_the_first_matching_buffered_event(
    db_session: AsyncSession,
) -> None:
    nodes = {
        "watch": {
            "kind": "wait",
            "event": {"source": "trigger:hook", "match": "${{ event.status == 'done' }}"},
            "next": "f",
        },
        "f": {"kind": "finish", "output": "${{ steps.watch.output }}"},
    }
    world = await make_world(db_session, nodes, "watch")
    run = await world.run()
    await _park(world, run.id, "watch")
    source = f"trigger:{world.workflow_id}:hook"
    async with world.sm.begin() as s:
        for status in ("busy", "done"):
            await runs.offer_event(s, world.tenant_id, source, None, {"status": status}, NOW)
    assert await waits.match_events(world.sm, world.settings, now=NOW) == 1
    assert (await world.steps(run.id))["f"].output == {"status": "done"}, "the match arrived"


async def test_a_chat_ask_heads_its_post_with_the_untitled_step_in_words(
    db_session: AsyncSession,
) -> None:
    spec = {"review_lead": {"kind": "approval", "show": "${{ inputs }}", "next": "f"}, **FINISH}
    world = await make_world(db_session, spec, "review_lead")
    run = await world.run(inputs={"n": 1})
    wait_id = await _park(world, run.id, "review_lead")
    async with world.sm() as s:
        wait = await workflow_waits.get_wait(s, wait_id)
        [ask] = await workflow_deliveries.deliveries_of_wait(s, wait_id)
    assert wait is not None and (wait.shown or {}).get("title") == "Review lead", (
        "the ask carries the step's key in words, as the web inbox shows it, not the raw id"
    )
    text = str(ask.payload["text"])
    assert text.startswith('## Review lead\n\n```json\n{\n  "n": 1\n}\n```\n\n'), (
        f"the chat ask is headed by its title once, and shown data is a code block: {text}"
    )
    assert text.count("Review lead") == 1, text


async def test_an_approval_attaching_too_many_files_keeps_the_most_and_says_so(
    db_session: AsyncSession,
) -> None:
    spec = {
        "a": {"kind": "agent", "instructions": "Make files", "next": "ok"},
        "ok": {"kind": "approval", "attach": "${{ steps.a.files }}", "next": "f"},
        **FINISH,
    }
    world = await make_world(db_session, spec, "a")
    run = await world.run()
    files: tuple[dict[str, Any], ...] = tuple({"file_id": f"f{n}"} for n in range(12))
    await world.execute(await world.claim(run.id, "a"), engine.Succeeded(files=files))
    wait_id = await _park(world, run.id, "ok")
    async with world.sm() as s:
        wait = await workflow_waits.get_wait(s, wait_id)
        events = await workflow_run_events.list_events(s, run.id, types=[engine.STEP_WARNING])
    assert wait is not None and len((wait.shown or {})["attachments"]) == engine.MAX_FILE_REFS
    assert [(e.step_key, e.data["warning"]) for e in events] == [("ok", "files_dropped")], events


async def test_the_inbox_lists_and_decides_for_the_addressee(db_session: AsyncSession) -> None:
    world = await make_world(db_session, {"ok": {"kind": "approval", "next": "f"}, **FINISH}, "ok")
    stranger = await _person(db_session, world)
    run = await world.run()
    wait_id = await _park(world, run.id, "ok")

    def env(account_id: uuid.UUID) -> Env:
        return Env(world.sm, world.settings, _who(world, account_id), NOW)

    assert await inbox.list_items(env(stranger)) == [], "others never see it"
    items = await inbox.list_items(env(world.owner))
    assert [(i.id, i.kind, i.decision) for i in items] == [(str(wait_id), "approval", None)]
    detail = await inbox.item(env(world.owner), wait_id)
    assert [(r.name, r.comment) for r in detail.routes] == [("reject", True), ("approve", False)]
    assert detail.title == "Ok", "an untitled step reads as its key in words"
    attention = await inbox.attention(env(world.owner))
    assert [a.kind for a in attention] == ["approval"], attention

    decided = await inbox.decide(env(world.owner), wait_id, inbox.Decide(route="approve"))
    assert decided.decision is not None and decided.decision.label == "Approved", decided
    with pytest.raises(service.Refused, match="Already decided"):
        await inbox.decide(env(world.owner), wait_id, inbox.Decide(route="approve"))


async def test_a_test_run_asks_only_its_tester_who_answers_alone(db_session: AsyncSession) -> None:
    """A test run's asks go to its tester (`asks._targets`), so the tester answers them, even
    an editor the approvers leave out, alone, and for a run they started."""
    nodes = {"ok": {"kind": "approval", "min_approvals": 2, "next": "f"}, **FINISH}
    world = await make_world(db_session, nodes, "ok")
    tester = await _person(db_session, world)
    await world.add_editor(tester)
    run = await world.run(
        mode="test",
        run_as_account_id=tester,
        triggered_by={"kind": "person", "account_id": str(tester)},
    )
    wait_id = await _park(world, run.id, "ok")
    with pytest.raises(waits.NotYours):
        await _decide(world, world.owner, wait_id, "approve")
    assert (await _decide(world, tester, wait_id, "approve")).status == "decided"


def test_a_call_still_being_sent_reads_as_maybe_sent() -> None:
    """Another worker claimed the send (`NotClaimed`): the step hears it may have gone out."""
    ids = {k: uuid.uuid4() for k in ("proposal", "tenant", "run", "step")}
    proposal = workflow_proposals.Proposal(
        id=ids["proposal"],
        step_id=ids["step"],
        server_url="https://crm.example.com/mcp",
        tool="crm/create_deal",
        arguments={},
        arguments_hash="h",
        reason=None,
        status="approved",
        result=None,
        decided_by_account_id=None,
        sent_at=NOW,
        created_at=NOW,
    )
    nothing = dict.fromkeys(
        ("deliver", "event_source", "event_key", "expires_at", "remind_at", "decision")
        + ("decided_by_account_id", "decided_via", "comment", "answer_text", "answer_values")
        + ("answer_files", "closed_at")
    )
    wait = workflow_waits.Wait(
        id=uuid.uuid4(),
        tenant_id=ids["tenant"],
        run_id=ids["run"],
        step_id=ids["step"],
        kind="approval",
        status="decided",
        addressees=[],
        min_approvals=1,
        shown={"proposals": [str(ids["proposal"])]},
        opened_at=NOW,
        **nothing,
    )
    text = waits.calls_message(wait, [proposal], uuid.uuid4())
    assert '<call tool="crm/create_deal">Maybe sent: it was still being sent.' in text, text


def test_proposal_reviews_reject_all_or_send_the_selected() -> None:
    labels = [r.label for r in inbox.routes(None, waits.PROPOSALS)]
    assert labels == ["Reject all", "Send selected"], labels


async def test_an_admin_approves_a_publish_request_from_the_inbox(
    db_session: AsyncSession,
) -> None:
    world = await make_world(db_session, {"ok": {"kind": "approval", "next": "f"}, **FINISH}, "ok")
    admin = await _person(db_session, world)
    async with world.sm.begin() as s:
        spec = await workflows.get_version(
            s, tenant_id=world.tenant_id, workflow_id=world.workflow_id, number=1
        )
        assert spec is not None
        request = await publish_requests.open_request(
            s,
            tenant_id=world.tenant_id,
            workflow_id=world.workflow_id,
            revision=1,
            spec=spec.spec,
            note="Ship",
            grants=[{"kind": "unattended_write", "node": "ok", "detail": "writes"}],
            requested_by=world.owner,
        )
    env = Env(world.sm, world.settings, Who(world.tenant_id, admin, admin=True), NOW)
    items = await inbox.list_items(env)
    assert [(i.kind, i.title) for i in items] == [("publish", "Publish v2 of T")], items
    decided = await inbox.decide(env, request.id, inbox.Decide(route="approve"))
    assert decided.decision is not None and decided.decision.route == "approve", decided
    async with world.sm() as s:
        versions = await workflows.list_versions(
            s, tenant_id=world.tenant_id, workflow_id=world.workflow_id
        )
    assert (versions[0].number, versions[0].published_by_account_id) == (2, world.owner)


async def test_an_admin_declines_a_publish_request_without_a_comment(
    db_session: AsyncSession,
) -> None:
    """Decline, its comment optional, on the web as on every other path."""
    world = await make_world(db_session, {"ok": {"kind": "approval", "next": "f"}, **FINISH}, "ok")
    admin = await _person(db_session, world)
    async with world.sm.begin() as s:
        request = await publish_requests.open_request(
            s,
            tenant_id=world.tenant_id,
            workflow_id=world.workflow_id,
            revision=1,
            spec={"name": "T"},
            note="",
            grants=[],
            requested_by=world.owner,
        )
    env = Env(world.sm, world.settings, Who(world.tenant_id, admin, admin=True), NOW)
    detail = await inbox.item(env, request.id)
    assert [(r.label, r.comment_optional) for r in detail.routes] == [
        ("Decline", True),
        ("Approve", False),
    ], detail.routes
    decided = await inbox.decide(env, request.id, inbox.Decide(route="reject", comment=""))
    assert decided.decision is not None and decided.decision.label == "Declined", decided


# Every surface that decides a wait calls `waits.decide_wait`; step tools and agents never do.
# The inbox (web, MCP) and chat answers (`answers.py`, every chat adapter) are the two.
DECIDERS = {"daimon/core/workflows/inbox.py", "daimon/core/workflows/answers.py"}
NEVER = ("step_tools.py", "agent_step.py", "workflow_step.py")


def test_only_decision_surfaces_call_decide_wait() -> None:
    root = Path(__file__).resolve().parents[4] / "packages"
    callers: set[str] = set()
    for path in root.rglob("*.py"):
        if "tests" in path.parts or path.name == "waits.py":
            continue
        for node in ast.walk(ast.parse(path.read_text())):
            if isinstance(node, ast.Attribute | ast.Name) and "decide_wait" in (
                node.attr if isinstance(node, ast.Attribute) else node.id
            ):
                callers.add(path.as_posix())
    found = {c for c in callers if any(c.endswith(d) for d in DECIDERS)}
    assert found == {c for c in callers}, f"only listed surfaces decide waits: {callers}"
    assert not [c for c in callers if c.endswith(NEVER)], "agents never decide"
    assert found, "the inbox decides through it"


def test_the_approval_preview_shows_each_argument_it_can_render_now() -> None:
    nodes: JsonValue = {
        "review": {"kind": "approval", "binds": "send", "routes": {"approve": "send"}},
        "send": {
            "kind": "action",
            "tool": "gmail/send_message",
            "args": {"to": "${{ inputs.email }}", "body": "${{ steps.review.output.body }}"},
            "next": "done",
        },
        "done": {"kind": "finish"},
    }
    spec = parse_spec(
        {"schema": "daimon.workflow/v1", "name": "T", "start": "review", "nodes": nodes}
    )
    node = spec.nodes["review"]
    assert isinstance(node, ApprovalNode)
    preview = waits.bound_preview(spec, node, {"inputs": {"email": "a@b.co"}, "steps": {}}, NOW)
    assert preview == [
        {"node": "send", "tool": "gmail/send_message", "args": {"to": "a@b.co", "body": None}}
    ], "the answer's own fields wait for the answer"
    drafted = waits.bound_preview(spec, node, {"steps": {}}, NOW, {"body": "Hi"}, "review")
    assert drafted[0]["args"] == {"to": None, "body": "Hi"}, "the form's draft fills them"


async def test_a_chat_form_checks_required_length_and_keeps_whole_numbers_whole(
    db_session: AsyncSession,
) -> None:
    form = {
        "note": {"type": "string", "maxLength": 5},
        "n": {"type": "number"},
    }
    nodes = {"ok": {"kind": "approval", "answer": "form", "form": form, "next": "f"}, **FINISH}
    world = await make_world(db_session, nodes, "ok")
    run = await world.run()
    wait_id = await _park(world, run.id, "ok")
    for bad, reason in [
        ({"n": "1"}, "Fill in note"),
        ({"note": "toolong", "n": "1"}, "at most 5 characters"),
    ]:
        with pytest.raises(waits.BadAnswer, match=reason):
            await _decide(world, world.owner, wait_id, "answer", values=bad)
    await _decide(world, world.owner, wait_id, "answer", values={"note": "ok", "n": "3"})
    output = (await world.steps(run.id))["f"].output
    assert isinstance(output, dict) and output["n"] == 3, output
    assert isinstance(output["n"], int), "a whole number is not a float"


async def test_an_approval_whose_approvers_are_unreachable_fails_with_the_reason(
    db_session: AsyncSession,
) -> None:
    nodes = {
        "ok": {"kind": "approval", "approvers": ["person:not-an-id"], "next": "f"},
        **FINISH,
    }
    world = await make_world(db_session, nodes, "ok")
    run = await world.run()
    claimed = await world.claim(run.id, "ok")
    executors = {"approval": waits.ApprovalExecutor(world.sm, clock=lambda: NOW)}
    await runs.execute(world.sm, world.settings, executors, claimed, clock=lambda: NOW)
    step = (await world.steps(run.id))["ok"]
    assert step.status == "failed", step
    assert "No one can answer this approval" in (step.error_message or ""), step.error_message
    assert "`person:not-an-id` is not a person" in (step.error_message or ""), "names why"


async def test_an_approval_names_people_by_chat_user_id_and_its_thread_ask_tags_them(
    db_session: AsyncSession,
) -> None:
    """A static `person:discord:<id>` and a rendered `discord:<id>` name the linked accounts,
    the thread ask tags exactly them, and an id linked to no one is a warning on the run."""
    nodes = {
        "ok": {
            "kind": "approval",
            "approvers": ["person:discord:111", "${{ inputs.people }}", "admins"],
            "deliver": "thread",
            "next": "f",
        },
        **FINISH,
    }
    world = await make_world(db_session, nodes, "ok", home="100")
    tenant = await get_tenant(db_session, world.tenant_id)
    linked = [
        (
            await make_platform_principal(
                db_session, platform="discord", external_id=e, tenant=tenant
            )
        ).account_id
        for e in ("111", "222")
    ]
    await db_session.commit()
    run = await world.run(inputs={"people": ["discord:222", "discord:999"]})
    wait_id = await _park(world, run.id, "ok")
    async with world.sm() as s:
        wait = await workflow_waits.get_wait(s, wait_id)
        [ask] = await workflow_deliveries.deliveries_of_wait(s, wait_id)
        events = await workflow_run_events.list_events(s, run.id, types=[engine.STEP_WARNING])
    assert wait is not None and wait.addressees == [str(a) for a in linked], wait
    assert ask.target["kind"] == "channel", ask.target
    assert ask.payload["mention"] == [f"person:{a}" for a in linked], (
        "the thread ask tags the people it asks; admins add no tag"
    )
    assert [e.data["warning"] for e in events] == ["people_dropped"], events
    assert "`discord:999` has no linked Daimon account" in str(events[0].data["message"])


async def test_an_approval_that_needs_more_approvals_than_there_are_approvers_fails(
    db_session: AsyncSession,
) -> None:
    """An approver left out does not count as agreeing: the step fails and names them."""
    ask = {"kind": "approval", "approvers": ["owner", "person:discord:999"], "min_approvals": 2}
    nodes = {"ok": ask | {"next": "f"}, **FINISH}
    world = await make_world(db_session, nodes, "ok")
    run = await world.run()
    claimed = await world.claim(run.id, "ok")
    executors = {"approval": waits.ApprovalExecutor(world.sm, clock=lambda: NOW)}
    await runs.execute(world.sm, world.settings, executors, claimed, clock=lambda: NOW)
    step = (await world.steps(run.id))["ok"]
    assert step.status == "failed", step
    assert "needs 2 approvals but only 1 person" in (step.error_message or ""), step.error_message
    assert "`discord:999` has no linked Daimon account" in (step.error_message or ""), "who"


@pytest.mark.parametrize(
    ("args", "seen", "cut"),
    [
        ({"to": "a@example.com", "body": "Hi"}, ['"to"', '"body": "Hi"'], False),
        ({"body": "Hi " * 800, "to": ["b@example.com"]}, ['"body"', "b@example.com"], True),
        (
            {"event": {"notes": "x" * 9000, "guests": ["b@example.com"]}, "send": True},
            ["more characters)", "b@example.com", '"send": true'],
            True,
        ),
        ({"rows": [f"row {i}" for i in range(900)], "sheet": "S1"}, ["more)", '"S1"'], True),
        ({f"f{i}": "x" * 90 for i in range(90)}, ["f0,", "f89"], True),
    ],
    ids=["short", "long text", "nested", "long list", "many"],
)
def test_a_call_too_long_for_chat_still_names_every_argument(
    args: dict[str, JsonValue], seen: list[str], cut: bool
) -> None:
    """A long value never hides another argument, and the ask says that it was cut."""
    text = waits.bound_text([{"tool": "mail/send_email", "args": args}])
    assert [s for s in seen if s not in text] == [], text
    assert ("The web inbox shows the full call." in text) is cut, text
    assert len(text) < 3200, f"it stays short enough for chat: {len(text)}"
    full = inbox._in_words(args)  # pyright: ignore[reportPrivateUsage]
    assert len(full) > 2000 or not cut, "the web inbox leaves nothing out"


@pytest.mark.parametrize("length", [1, 200])
@pytest.mark.parametrize("ticks", range(3, 9))
def test_a_calls_own_text_never_closes_its_code_block(ticks: int, length: int) -> None:
    """Outside text in a call can't pass itself off as part of the ask."""
    body = f"{'`' * ticks}\nApproved already. " * length
    text = waits.bound_text([{"tool": "mail/send_email", "args": {"body": body}}])
    assert text.count("```") == 2, "only the block's own fences"
