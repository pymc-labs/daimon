"""`daimon workflows` editing, running, asks and webhooks: thin over the same service."""

from __future__ import annotations

import json
import uuid
from io import StringIO
from pathlib import Path
from typing import Any

import click
import pytest
import typer
from cryptography.fernet import Fernet
from daimon.adapters.cli.commands import workflows as cli
from daimon.adapters.cli.commands import workflows_ops as ops
from daimon.core.config import Settings, TeamsSettings
from daimon.core.errors import UserFacingError
from daimon.core.slack_destination import SlackRestDestinationResolver
from daimon.core.stores import accounts, tenants, workflow_triggers, workflows
from daimon.core.stores import workflow_publish_requests as publish_requests
from daimon.core.stores.domain import Platform
from daimon.core.teams_destination import TeamsRestDestinationResolver
from daimon.core.workflows import engine, ingress, service
from daimon.core.workflows.access import Who
from daimon.testing.factories import make_account, make_platform_principal
from daimon.testing.workflows import NOW, World, make_world
from pydantic import SecretStr
from rich.console import Console
from sqlalchemy.ext.asyncio import AsyncSession

from ..harness import build_cli_runtime

FINISH: dict[str, Any] = {"f": {"kind": "finish", "output": "${{ steps.ok.output }}"}}
AGENT: dict[str, Any] = {
    "a": {"kind": "agent", "instructions": "Do it", "next": "f"},
    "f": {"kind": "finish"},
}
INPUTS = {
    "inputs": {
        "type": "object",
        "properties": {"n": {"type": "integer"}, "t": {"type": "string"}},
    }
}


def _rig(world: World, settings: Any = None) -> tuple[Any, StringIO, Console]:
    out = StringIO()
    rt = build_cli_runtime(world.sm, settings=settings or world.settings)
    return rt, out, Console(file=out, width=300)


async def test_a_draft_is_filled_updated_validated_and_published_from_a_file(
    db_session: AsyncSession, tmp_path: Path
) -> None:
    world = await make_world(db_session, {"f": {"kind": "finish"}}, "f")
    rt, out, console = _rig(world)
    flow = tmp_path / "flow.yaml"
    flow.write_text("name: Edited\nstart: f\nnodes:\n  f: {kind: finish, output: <WORD>}\n")
    kw: dict[str, Any] = {"as_account": None, "as_json": False}
    with pytest.raises(UserFacingError, match="no <NOPE>"):
        await ops.update_draft(
            rt, console, world.tenant_id, world.workflow_id, flow, ["NOPE=1"], **kw
        )

    assert await ops.update_draft(
        rt, console, world.tenant_id, world.workflow_id, flow, ["WORD=hi"], **kw
    ), "it validates"
    assert "Saved revision 2." in out.getvalue(), out.getvalue()
    env = service.Env(world.sm, world.settings, Who(world.tenant_id, world.owner, admin=True), NOW)
    assert (await service.get_draft(env, world.workflow_id)).spec["nodes"]["f"]["output"] == "hi"

    flow.write_text(
        "name: Edited\nstart: a\nnodes:\n  a: {kind: transform, next: ghost, set: {}}\n"
    )
    assert not await ops.validate_draft(
        rt, console, world.tenant_id, world.workflow_id, flow, [], **kw
    ), "an error is reported"
    assert "error [a]" in out.getvalue(), out.getvalue()
    assert "Places not checked" in out.getvalue(), "X22: no resolver, so it says so"
    with pytest.raises(UserFacingError, match="Fix 1 problem"):
        await ops.update_draft(rt, console, world.tenant_id, world.workflow_id, flow, [], **kw)
        await ops.publish_draft(rt, console, world.tenant_id, world.workflow_id, "", **kw)

    flow.write_text("name: Edited\nstart: f\nnodes:\n  f: {kind: finish}\n")
    await ops.update_draft(rt, console, world.tenant_id, world.workflow_id, flow, [], **kw)
    await ops.publish_draft(rt, console, world.tenant_id, world.workflow_id, "ship", **kw)
    assert "Published version 2." in out.getvalue(), out.getvalue()


@pytest.mark.parametrize(
    ("platform", "resolver"),
    [("slack", SlackRestDestinationResolver), ("teams", TeamsRestDestinationResolver)],
)
async def test_as_a_slack_or_teams_member_places_are_checked_with_the_platform(
    db_session: AsyncSession, platform: Platform, resolver: type
) -> None:
    world = await make_world(db_session, {"f": {"kind": "finish"}}, "f", platform=platform)
    tenant = await tenants.get_tenant(db_session, world.tenant_id)
    owner = await accounts.get_account(db_session, world.owner)
    assert tenant is not None and owner is not None
    await make_platform_principal(
        db_session, platform=platform, external_id="u1", tenant=tenant, account=owner
    )
    await db_session.commit()
    teams = TeamsSettings(client_id="a", client_secret=SecretStr("s"), tenant_id=str(uuid.uuid4()))
    rt, _, _ = _rig(world, world.settings.model_copy(update={"teams": teams}))
    env = await cli.operator_env(rt, world.tenant_id, owner=world.owner)
    assert isinstance(env.destinations, resolver), env.destinations


async def test_a_publish_request_is_approved_or_denied_with_a_comment(
    db_session: AsyncSession,
) -> None:
    world = await make_world(db_session, {"f": {"kind": "finish"}}, "f")
    rt, out, console = _rig(world)

    async def request(note: str) -> uuid.UUID:
        async with world.sm.begin() as s:
            version = await workflows.get_version(
                s, tenant_id=world.tenant_id, workflow_id=world.workflow_id, number=1
            )
            assert version is not None
            return (
                await publish_requests.open_request(
                    s,
                    tenant_id=world.tenant_id,
                    workflow_id=world.workflow_id,
                    revision=1,
                    spec=version.spec,
                    note=note,
                    grants=[],
                    requested_by=world.owner,
                )
            ).id

    first = await request("a")
    await ops.list_inbox(
        rt, console, world.tenant_id, include_decided=False, as_account=None, as_json=True
    )
    assert str(first) in out.getvalue(), "an admin sees the open request"
    await ops.decide_publish(
        rt, console, world.tenant_id, first, approve=False, comment="No",
        as_account=None, as_json=False,
    )  # fmt: skip
    await ops.decide_publish(
        rt, console, world.tenant_id, await request("b"), approve=True, comment=None,
        as_account=None, as_json=False,
    )  # fmt: skip
    assert "The request is rejected." in out.getvalue(), out.getvalue()
    assert "The request is approved." in out.getvalue(), out.getvalue()


def test_deny_publish_takes_an_optional_comment() -> None:
    """A decline needs no comment on any path (MCP, chat, web, CLI)."""
    command = typer.main.get_command(ops.ops_app)
    assert isinstance(command, click.Group), command
    deny = command.commands["deny-publish"]
    (comment,) = [p for p in deny.params if p.name == "comment"]
    assert not comment.required, "--comment is optional"


async def test_a_run_starts_with_typed_inputs_is_shown_followed_and_forked(
    db_session: AsyncSession,
) -> None:
    world = await make_world(db_session, AGENT, "a", spec_fields=INPUTS)
    rt, out, console = _rig(world)
    kw: dict[str, Any] = {"as_account": None, "as_json": False}
    started = await ops.start_workflow(
        rt, console, world.tenant_id, world.workflow_id, ["n=3", "t=3"], test=False, **kw
    )
    run_id = uuid.UUID(started.id)
    assert "Run 1 of T: running." in out.getvalue(), out.getvalue()
    assert (await world.get(run_id)).inputs == {"n": 3, "t": "3"}, "typed by the input schema"
    with pytest.raises(UserFacingError, match="not a valid integer"):
        await ops.start_workflow(
            rt, console, world.tenant_id, world.workflow_id, ["n=x"], test=False, **kw
        )

    async def fail_then_look(_: float) -> None:
        await world.execute(await world.claim(run_id, "a"), engine.Failed("agent", "no"))

    ended = await ops.follow_run(
        rt, console, world.tenant_id, run_id, interval=0, sleep=fail_then_look, **kw
    )
    assert ended == "failed", "the loop waits through a running run to its end"
    text = out.getvalue()
    assert "run.queued" in text and "step.failed" in text, text
    assert "Ended failed." in text, text

    await ops.show_run(rt, console, world.tenant_id, run_id, **kw)
    assert "Failed at a:" in out.getvalue(), out.getvalue()
    await ops.list_events(rt, console, world.tenant_id, run_id, 0, as_account=None, as_json=True)
    rows = json.loads(out.getvalue().splitlines()[-1])
    assert [r["type"] for r in rows][0] == "run.queued", rows
    after = await ops.fork_run(rt, console, world.tenant_id, run_id, "a", **kw)
    assert after.number == 2, "a fork is a new run"


async def test_publishing_approves_what_it_needs_and_an_agents_request_is_decided_as_a_person(
    db_session: AsyncSession,
) -> None:
    world = await make_world(
        db_session,
        {"f": {"kind": "finish"}},
        "f",
        spec_fields={"triggers": [{"id": "hook", "kind": "webhook"}]},
    )
    # Its runs act as the publisher, who needs a chat account.
    tenant = await tenants.get_tenant(db_session, world.tenant_id)
    owner = await accounts.get_account(db_session, world.owner)
    await make_platform_principal(
        db_session, platform="discord", external_id="u1", tenant=tenant, account=owner
    )
    await db_session.commit()
    rt, out, console = _rig(world)
    kw: dict[str, Any] = {"as_account": world.owner, "as_json": False}
    await ops.publish_draft(rt, console, world.tenant_id, world.workflow_id, "ship", **kw)
    assert "2" in out.getvalue(), out.getvalue()
    agent = service.Env(
        world.sm, world.settings, Who(world.tenant_id, world.owner, external=True), NOW
    )
    await service.request_publish(agent, world.workflow_id, "")
    async with world.sm() as s:
        pending = await publish_requests.pending_request(
            s, tenant_id=world.tenant_id, workflow_id=world.workflow_id
        )
    assert pending is not None
    await ops.decide_publish(
        rt, console, world.tenant_id, pending.id, approve=True, comment=None, **kw
    )
    async with world.sm() as s:
        live = await workflows.get_version(
            s, tenant_id=world.tenant_id, workflow_id=world.workflow_id, number=3
        )
    assert live is not None and live.maker_account_id == world.owner, "as the person named"


async def test_a_test_run_starts_on_the_draft(db_session: AsyncSession) -> None:
    world = await make_world(db_session, AGENT, "a")
    rt, _, console = _rig(world)
    started = await ops.start_workflow(
        rt,
        console,
        world.tenant_id,
        world.workflow_id,
        [],
        test=True,
        as_account=None,
        as_json=False,
    )
    assert (await world.get(uuid.UUID(started.id))).mode == "test", (
        "--test runs the draft as a test"
    )


async def test_a_runner_starts_a_live_run_typed_by_the_live_inputs_and_a_test_by_the_draft(
    db_session: AsyncSession,
) -> None:
    """The live run's `--input` follows the published inputs, which a runner who can't edit
    reads; only `--test` follows the draft."""
    world = await make_world(db_session, AGENT, "a", spec_fields=INPUTS)
    tenant = await tenants.get_tenant(db_session, world.tenant_id)
    assert tenant is not None
    runner = await make_account(db_session, tenant=tenant)
    await db_session.commit()
    async with world.sm.begin() as s:
        await workflows.update_settings(
            s, tenant_id=world.tenant_id, workflow_id=world.workflow_id, visibility="shared"
        )
        await workflows.set_access(
            s, tenant_id=world.tenant_id, workflow_id=world.workflow_id, role="runner",
            granted_by=world.owner, account_id=runner.id,
        )  # fmt: skip
        flow = await workflows.get_workflow(
            s, tenant_id=world.tenant_id, workflow_id=world.workflow_id
        )
        assert flow is not None
        drafted = flow.draft_spec | {
            "inputs": {"type": "object", "properties": {"n": {"type": "string"}}}
        }
        await workflows.save_draft(
            s, tenant_id=world.tenant_id, workflow_id=world.workflow_id,
            base_revision=flow.draft_revision, spec=drafted, account_id=world.owner,
        )  # fmt: skip
    rt, _, console = _rig(world)
    kw: dict[str, Any] = {"as_json": False}
    live = await ops.start_workflow(
        rt, console, world.tenant_id, world.workflow_id, ["n=3"], test=False,
        as_account=runner.id, **kw,
    )  # fmt: skip
    assert (await world.get(uuid.UUID(live.id))).inputs == {"n": 3}, "typed by the live inputs"
    test = await ops.start_workflow(
        rt, console, world.tenant_id, world.workflow_id, ["n=3"], test=True,
        as_account=world.owner, **kw,
    )  # fmt: skip
    assert (await world.get(uuid.UUID(test.id))).inputs == {"n": "3"}, "typed by the draft's"


async def test_an_import_fills_the_placeholders_it_is_given(
    db_session: AsyncSession, tmp_path: Path
) -> None:
    world = await make_world(db_session, {"f": {"kind": "finish"}}, "f")
    rt, _, console = _rig(world)
    flow = tmp_path / "flow.yaml"
    flow.write_text("name: In\nstart: f\nnodes:\n  f: {kind: finish, output: <WORD>}\n")
    made = await cli.import_workflow(rt, console, world.tenant_id, flow, world.owner, ["WORD=hi"])
    env = service.Env(world.sm, world.settings, Who(world.tenant_id, world.owner, admin=True), NOW)
    assert (await service.get_draft(env, made)).spec["nodes"]["f"]["output"] == "hi"


async def test_an_ask_is_answered_only_as_the_member_it_is_for(db_session: AsyncSession) -> None:
    nodes = {
        "ok": {"kind": "approval", "next": "g"},
        "g": {
            "kind": "approval",
            "answer": "form",
            "form": {"n": {"type": "integer"}},
            "next": "f",
        },
        "f": {"kind": "finish", "output": "${{ steps.g.output }}"},
    }
    world = await make_world(db_session, nodes, "ok")
    rt, out, console = _rig(world)
    run = await world.run()
    first = await world.park(run.id, "ok")
    kw: dict[str, Any] = {"as_json": False, "comment": None, "selected": [], "reject": False}

    await ops.list_inbox(
        rt, console, world.tenant_id, include_decided=False, as_account=world.owner, as_json=True
    )
    assert str(first) in out.getvalue(), "the ask is in its member's inbox"
    with pytest.raises(UserFacingError, match=r"nothing waiting.*--as <person>"):
        await ops.answer_item(
            rt, console, world.tenant_id, first, [], route=None, as_account=None, **kw
        )
    await ops.answer_item(
        rt, console, world.tenant_id, first, [], route=None, as_account=world.owner, **kw
    )
    assert ": Approved." in out.getvalue(), out.getvalue()

    second = await world.park(run.id, "g")
    with pytest.raises(UserFacingError, match="not a valid integer"):
        await ops.answer_item(
            rt, console, world.tenant_id, second, ["n=x"], route=None, as_account=world.owner, **kw
        )
    await ops.answer_item(
        rt, console, world.tenant_id, second, ["n=2"], route=None, as_account=world.owner, **kw
    )
    assert (await world.steps(run.id))["f"].output["values"] == {"n": 2}, (
        "the form value is a number"
    )


async def test_a_webhook_shows_rotates_lists_deliveries_and_replays_one(
    db_session: AsyncSession,
) -> None:
    hook = {
        "id": "hook",
        "kind": "webhook",
        "verify": "bearer",
        "inputs": {"t": "${{ payload.t }}"},
    }
    world = await make_world(
        db_session,
        {"f": {"kind": "finish"}},
        "f",
        spec_fields={"triggers": [hook], **INPUTS},
    )
    settings = Settings.model_validate(
        {
            **world.settings.model_dump(),
            "features": {"workflows": "on", "workflow_webhooks": "on"},
            "crypto": {"keys": [Fernet.generate_key().decode()]},
        }
    )
    rt, out, console = _rig(world, settings)
    base = "https://daimon.example"
    await ops.webhook_info(
        rt, console, world.tenant_id, world.workflow_id, "hook", base, as_json=False
    )
    assert f"Live URL: {base}/" in out.getvalue(), out.getvalue()
    await ops.webhook_rotate(
        rt,
        console,
        world.tenant_id,
        world.workflow_id,
        "hook",
        overlap="none",
        secret=None,
        as_json=True,
    )
    secret = json.loads(out.getvalue().splitlines()[-1])["secret"]
    async with world.sm() as s:
        trigger = await workflow_triggers.find_trigger(
            s, tenant_id=world.tenant_id, workflow_id=world.workflow_id, key="hook"
        )
    assert trigger is not None
    reply = await ingress.receive(
        world.sm,
        settings,
        trigger_id=str(trigger.id),
        test=False,
        headers={"authorization": f"Bearer {secret}", "content-type": "application/json"},
        body=b'{"t": "x"}',
        now=NOW,
    )
    assert reply.status == 202, reply
    await ops.webhook_deliveries(
        rt, console, world.tenant_id, world.workflow_id, "hook", as_json=True
    )
    delivery = json.loads(out.getvalue().splitlines()[-1])[0]
    assert (delivery["outcome"], delivery["verified"]) == ("accepted", True), delivery
    assert delivery["reason"] == "", "a delivery that started a run needs no reason"
    wrong = await ingress.receive(
        world.sm,
        settings,
        trigger_id=str(trigger.id),
        test=False,
        headers={"authorization": "Bearer wrong", "content-type": "application/json"},
        body=b"{}",
        now=NOW,
    )
    assert wrong.status == 401, wrong
    await ops.webhook_deliveries(
        rt, console, world.tenant_id, world.workflow_id, "hook", as_json=True
    )
    rejected = next(
        d for d in json.loads(out.getvalue().splitlines()[-1]) if d["outcome"] == "rejected"
    )
    assert rejected["reason"] == "The signature did not match", rejected
    await ops.webhook_replay(
        rt,
        console,
        world.tenant_id,
        world.workflow_id,
        "hook",
        delivery["id"],
        as_account=None,
        as_json=False,
    )
    assert "Run 1: accepted." in out.getvalue(), out.getvalue()


async def test_the_saved_state_is_shown_then_cleared(db_session: AsyncSession) -> None:
    world = await make_world(db_session, {"f": {"kind": "finish"}}, "f")
    rt, out, console = _rig(world)
    async with world.sm.begin() as s:
        await workflows.merge_state(
            s, tenant_id=world.tenant_id, workflow_id=world.workflow_id, patch={"seen": 3}, now=NOW
        )
    await cli.show_state(rt, console, world.tenant_id, world.workflow_id)
    assert json.loads(out.getvalue()) == {"seen": 3}, out.getvalue()
    await cli.clear_state(rt, console, world.tenant_id, world.workflow_id)
    assert "The saved state is cleared." in out.getvalue(), out.getvalue()
    await cli.show_state(rt, console, world.tenant_id, world.workflow_id)
    assert out.getvalue().rstrip().endswith("{}"), out.getvalue()


def test_set_and_pairs_refuse_what_they_cannot_read() -> None:
    assert cli.fill("a: <X> <Y>", ["X=1", "Y=b=c"]) == "a: 1 b=c"
    with pytest.raises(UserFacingError, match="name=value"):
        cli.pairs(["nope"], "--input")


async def test_a_sealed_runs_step_outputs_show_only_to_the_person_it_ran_as(
    db_session: AsyncSession,
) -> None:
    nodes = {
        "t": {"kind": "transform", "set": {"double": "${{ inputs.n * 2 }}"}, "next": "f"},
        "f": {"kind": "finish"},
    }
    sealed = {**INPUTS, "sealed": True, "visibility": "private"}
    world = await make_world(db_session, nodes, "t", spec_fields=sealed)
    await world.grant_all()
    run = await world.run_by(world.owner, inputs={"n": 3})
    rt, out, console = _rig(world)
    shown: dict[str, list[dict[str, Any]]] = {}
    for who, account in (("run_as", world.owner), ("operator", None)):
        await ops.show_run(
            rt, console, world.tenant_id, run.id, as_account=account, as_json=False, outputs=True
        )
        shown[who] = json.loads(out.getvalue().splitlines()[-1])
    assert {r["key"]: r["output"] for r in shown["run_as"]}["t"] == {"double": 6}
    assert [(r["input"], r["output"]) for r in shown["operator"]] == [({}, None)] * 2
