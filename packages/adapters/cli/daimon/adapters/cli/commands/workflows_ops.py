"""Workflows operator CLI, the working half: edit and publish a draft, start, follow and fork
runs, answer asks and publish requests, look after a webhook.

Each command is a thin wrapper over the service call the web app makes. As the commands in
`workflows` they act in one `--tenant` as the deployment operator, a workspace admin;
`--as` acts as a member instead, as themselves, which an ask for them, a draft of theirs and
a run for them need. Each refuses while `workflows` is Off.
"""

from __future__ import annotations

import asyncio
import dataclasses
import json
import uuid
from collections.abc import Awaitable, Callable, Mapping, Sequence
from datetime import UTC, datetime
from pathlib import Path
from typing import Annotated, Any

import typer
from daimon.adapters.cli.commands.workflows import (
    FILE_ARGUMENT,
    SET_HELP,
    Tenant,
    fill,
    in_runtime,
    operator_env,
    pairs,
    read_file,
    said,
)
from daimon.adapters.cli.flags import JSON_OPTION
from daimon.adapters.cli.output import emit_rows
from daimon.adapters.cli.runtime import CliRuntime
from daimon.core.errors import UserFacingError
from daimon.core.workflows import exchange, inbox, run_views, service, webhooks
from daimon.core.workflows.validate import Validation
from pydantic import BaseModel, JsonValue
from rich.console import Console

ops_app = typer.Typer(help="Edit, publish, run and follow workflows; answer asks.")
webhook_app = typer.Typer(help="A webhook trigger: its URL, secret and deliveries.")
ops_app.add_typer(webhook_app, name="webhook")

As = Annotated[
    uuid.UUID | None,
    typer.Option("--as", help="Act as this member, as themselves, instead of as the operator."),
]
Json = Annotated[bool, JSON_OPTION]
SetOption = Annotated[list[str] | None, typer.Option("--set", help=SET_HELP)]
#: A run ends in one of these; the rest are still going.
_GOOD = "succeeded"


class _EventLine(BaseModel):
    seq: int
    at: str
    type: str
    step: str
    detail: str


class _InboxLine(BaseModel):
    id: str
    kind: str
    workflow: str
    run: str
    step: str
    title: str
    since: str
    decided: str


class _DeliveryLine(BaseModel):
    id: str
    received_at: str
    outcome: str
    status: int
    verified: bool
    run: str
    reason: str


def _say_text(console: Console, text: str) -> None:
    console.print(text, markup=False, highlight=False, soft_wrap=True)


def _say_json(console: Console, model: BaseModel) -> None:
    console.print(model.model_dump_json(), markup=False, highlight=False, soft_wrap=True)


def typed(raw: str, schema: Mapping[str, Any] | None) -> JsonValue:
    """A command-line value as its field's type: numbers, booleans, objects and lists read
    as JSON when the schema says so, anything else is text."""
    kind = (schema or {}).get("type")
    if kind not in ("integer", "number", "boolean", "object", "array"):
        return raw
    try:
        return json.loads(raw)
    except ValueError as err:
        raise UserFacingError(f"{raw!r} is not a valid {kind}.") from err


def _values(
    items: Sequence[str], flag: str, schema: Mapping[str, Any] | None
) -> dict[str, JsonValue]:
    """`name=value` options typed by an object schema's properties."""
    fields: Mapping[str, Any] = (schema or {}).get("properties") or {}
    return {k: typed(v, fields.get(k)) for k, v in pairs(items, flag).items()}


def _problems(console: Console, validation: Validation) -> None:
    for problem in [*validation.errors, *validation.warnings]:
        where = f" [{problem.node}]" if problem.node else ""
        _say_text(console, f"{problem.severity}{where}: {problem.message}")
    for grant in validation.grants:
        _say_text(console, f"needs approval, {grant.kind}: {grant.detail}")


def _spec_of(path: Path, values: Sequence[str]) -> dict[str, Any]:
    try:
        return exchange.parse(fill(read_file(path), values))
    except exchange.NotAWorkflow as err:
        raise UserFacingError(str(err)) from err


async def update_draft(
    rt: CliRuntime,
    console: Console,
    tenant_id: uuid.UUID,
    workflow_id: uuid.UUID,
    path: Path,
    values: Sequence[str],
    *,
    as_account: uuid.UUID | None,
    as_json: bool,
) -> bool:
    """Replace the draft with the file's workflow. A draft with problems saves anyway;
    returns whether it validates."""
    env = await operator_env(rt, tenant_id, owner=as_account)
    spec = _spec_of(path, values)
    current = await said(service.get_draft(env, workflow_id))
    draft = await said(
        service.save_draft(env, workflow_id, base_revision=current.revision, spec=spec)
    )
    if as_json:
        _say_json(console, draft.validation)
    else:
        _say_text(console, f"Saved revision {draft.revision}.")
        _problems(console, draft.validation)
    return not draft.validation.errors


async def validate_draft(
    rt: CliRuntime,
    console: Console,
    tenant_id: uuid.UUID,
    workflow_id: uuid.UUID,
    path: Path | None,
    values: Sequence[str],
    *,
    as_account: uuid.UUID | None,
    as_json: bool,
) -> bool:
    """The draft's problems, or a file's without saving it; returns whether none is an error."""
    env = await operator_env(rt, tenant_id, owner=as_account)
    spec = (
        _spec_of(path, values) if path else (await said(service.get_draft(env, workflow_id))).spec
    )
    found = await said(service.validate(env, workflow_id, spec))
    if as_json:
        _say_json(console, found)
    else:
        _problems(console, found)
        if env.destinations is None:
            # Only `--as` a member reads the platform; publish checks the same.
            _say_text(console, "Places not checked with the chat platform; each run checks them.")
        _say_text(console, "It has no errors." if not found.errors else "It has errors.")
    return not found.errors


async def publish_draft(
    rt: CliRuntime,
    console: Console,
    tenant_id: uuid.UUID,
    workflow_id: uuid.UUID,
    note: str,
    *,
    request: bool,
    as_account: uuid.UUID | None,
    as_json: bool,
) -> None:
    """Publish the draft as the next version, or ask an admin to approve it."""
    env = await operator_env(rt, tenant_id, owner=as_account)
    made = await said(
        (service.request_publish if request else service.publish)(env, workflow_id, note)
    )
    if as_json:
        _say_json(console, made)
    elif request:
        _say_text(console, "Asked an admin to approve it. Find it with `workflows inbox`.")
    else:
        _say_text(console, f"Published version {made.live_version}.")


async def decide_publish(
    rt: CliRuntime,
    console: Console,
    tenant_id: uuid.UUID,
    request_id: uuid.UUID,
    *,
    approve: bool,
    comment: str | None,
    as_json: bool,
) -> None:
    env = await operator_env(rt, tenant_id)
    decided = await said(
        service.decide_publish_request(env, request_id, approve=approve, comment=comment)
    )
    if as_json:
        _say_json(console, decided)
    else:
        _say_text(console, f"The request is {decided.status}.")


def _mark(cost: run_views.RunSummary | run_views.StepRun) -> str:
    """A cost billed at an estimate says so (replaced if the gateway's record is read later)."""
    return " (estimate)" if cost.cost_estimated else ""


def _run_line(run: run_views.RunSummary) -> str:
    return (
        f"Run {run.number} of {run.workflow.get('name', '')}"
        f"{' (test)' if run.test else ''}: {run.status}. Id {run.id}."
    )


async def start_workflow(
    rt: CliRuntime,
    console: Console,
    tenant_id: uuid.UUID,
    workflow_id: uuid.UUID,
    inputs: Sequence[str],
    *,
    test: bool,
    as_account: uuid.UUID | None,
    as_json: bool,
) -> run_views.RunSummary:
    """A manual run of the live version, or with `test` of the draft."""
    env = await operator_env(rt, tenant_id, owner=as_account)
    # Typed by the spec the run runs: only a test run reads the draft, which a runner may not.
    shown = await said(
        service.get_draft(env, workflow_id) if test else service.get(env, workflow_id)
    )
    started = await said(
        service.start(
            env,
            workflow_id,
            _values(inputs, "--input", shown.spec.get("inputs")),
            test={} if test else None,
        )
    )
    if as_json:
        _say_json(console, started)
    else:
        _say_text(console, _run_line(started))
    return started


async def fork_run(
    rt: CliRuntime,
    console: Console,
    tenant_id: uuid.UUID,
    run_id: uuid.UUID,
    step: str | None,
    *,
    as_account: uuid.UUID | None,
    as_json: bool,
) -> run_views.RunSummary:
    """A new run that reuses the finished steps before `step`; with none, the run again."""
    env = await operator_env(rt, tenant_id, owner=as_account)
    forked = await said(service.rerun(env, run_id, step=step))
    if as_json:
        _say_json(console, forked)
    else:
        _say_text(console, _run_line(forked))
    return forked


async def show_run(
    rt: CliRuntime,
    console: Console,
    tenant_id: uuid.UUID,
    run_id: uuid.UUID,
    *,
    as_account: uuid.UUID | None,
    as_json: bool,
    outputs: bool = False,
) -> None:
    env = await operator_env(rt, tenant_id, owner=as_account)
    run = await said(service.get_run(env, run_id))
    if outputs:
        # Each step's input and output as the web view shows them to this reader: a sealed
        # run's only to the person it ran as.
        steps = [await said(service.step(env, run_id, s.key, None)) for s in run.steps]
        rows = [{"key": d.key, "input": d.input, "output": d.output} for d in steps]
        _say_text(console, json.dumps(rows, default=str))
        return
    if as_json:
        _say_json(console, run)
        return
    _say_text(console, _run_line(run))
    waiting = f" ({run.waiting_reason})" if run.waiting_reason else ""
    _say_text(
        console,
        f"Now: {run.current_step or 'none'}{waiting}. Cost ${run.cost_usd:.4f}{_mark(run)}.",
    )
    if run.failure:
        _say_text(console, f"Failed at {run.failure.step}: {run.failure.reason}.")
    for s in run.steps:
        _say_text(console, f"  {s.key}: {s.status}, ${s.cost_usd:.4f}{_mark(s)}")


def _event_lines(events: Sequence[run_views.RunEvent]) -> list[_EventLine]:
    return [
        _EventLine(seq=e.seq, at=e.at, type=e.type, step=e.step or "", detail=e.detail)
        for e in events
    ]


async def list_events(
    rt: CliRuntime,
    console: Console,
    tenant_id: uuid.UUID,
    run_id: uuid.UUID,
    after: int,
    *,
    as_account: uuid.UUID | None,
    as_json: bool,
) -> None:
    env = await operator_env(rt, tenant_id, owner=as_account)
    events, _ = await said(service.run_events(env, run_id, after))
    emit_rows(
        console, _event_lines(events), columns=tuple(_EventLine.model_fields), as_json=as_json
    )


async def follow_run(
    rt: CliRuntime,
    console: Console,
    tenant_id: uuid.UUID,
    run_id: uuid.UUID,
    *,
    interval: float,
    as_account: uuid.UUID | None,
    as_json: bool,
    sleep: Callable[[float], Awaitable[None]] = asyncio.sleep,
) -> str:
    """Print the ledger as it grows, and where the run is whenever that changes, until it
    ends. Returns the status it ended in."""
    env = await operator_env(rt, tenant_id, owner=as_account)
    after, last = 0, ""
    while True:
        env = dataclasses.replace(env, now=datetime.now(UTC))
        events, ended = await said(service.run_events(env, run_id, after))
        for e in events:
            if as_json:
                _say_json(console, e)
            else:
                _say_text(console, f"#{e.seq} {e.at} {e.type} {e.step or ''} {e.detail}".rstrip())
        after = events[-1].seq if events else after
        run = await said(service.get_run(env, run_id))
        here = f"{run.status}|{run.waiting_reason}|{run.current_step}"
        if here != last and not as_json:
            waiting = f" ({run.waiting_reason})" if run.waiting_reason else ""
            _say_text(console, f"Run {run.number}: {run.status}{waiting}, at {run.current_step}.")
        last = here
        if ended:
            if not as_json:
                _say_text(console, f"Ended {run.status}. Cost ${run.cost_usd:.4f}{_mark(run)}.")
            return run.status
        await sleep(interval)


async def list_inbox(
    rt: CliRuntime,
    console: Console,
    tenant_id: uuid.UUID,
    *,
    include_decided: bool,
    as_account: uuid.UUID | None,
    as_json: bool,
) -> None:
    """Open asks the caller may answer, and publish requests when it is an admin."""
    env = await operator_env(rt, tenant_id, owner=as_account)
    page = await said(inbox.items_page(env))  # only the full page lists publish requests
    rows = [
        _InboxLine(
            id=i.id,
            kind=i.kind,
            workflow=i.workflow.get("name", ""),
            run=str(i.run.get("number", "")) if i.run else "",
            step=i.step or "",
            title=i.title,
            since=i.since,
            decided=i.decision.label if i.decision else "",
        )
        for i in page.rows
        if include_decided or not i.decision
    ]
    emit_rows(console, rows, columns=tuple(_InboxLine.model_fields), as_json=as_json)


def _route(detail: inbox.InboxDetail, route: str | None, reject: bool) -> str:
    """The answer to send: the one named, `reject`, or the approval or answer the item takes."""
    if route:
        return route
    names = [r.name for r in detail.routes]
    for wanted in ("reject",) if reject else ("approve", "answer"):
        if wanted in names:
            return wanted
    raise UserFacingError(f"This item takes {', '.join(names) or 'no answer'}. Pass --route.")


async def answer_item(
    rt: CliRuntime,
    console: Console,
    tenant_id: uuid.UUID,
    item_id: uuid.UUID,
    values: Sequence[str],
    *,
    route: str | None,
    reject: bool,
    comment: str | None,
    selected: Sequence[str],
    as_account: uuid.UUID | None,
    as_json: bool,
) -> None:
    """Answer one ask: approve (the default) or reject it, or send a form's values."""
    env = await operator_env(rt, tenant_id, owner=as_account)
    try:
        detail = await said(inbox.item(env, item_id))
    except UserFacingError as err:
        if as_account is not None:
            raise
        # Asks are for members: the operator has none of their own.
        raise UserFacingError(f"{err} To answer for a member, pass --as <person>.") from err
    body = inbox.Decide(
        route=_route(detail, route, reject),
        comment=comment,
        selected=list(selected) or None,
        values=_values(values, "--value", detail.form),
    )
    decided = await said(inbox.decide(env, item_id, body))
    if as_json:
        _say_json(console, decided)
    else:
        label = decided.decision.label if decided.decision else "Counted"
        _say_text(console, f"{decided.title}: {label}.")


def _base_url(rt: CliRuntime, given: str | None) -> str:
    if given:
        return given
    if rt.settings.web is None:
        raise UserFacingError("Pass --base-url, or set DAIMON_WEB__PUBLIC_URL.")
    return str(rt.settings.web.public_url)


async def webhook_info(
    rt: CliRuntime,
    console: Console,
    tenant_id: uuid.UUID,
    workflow_id: uuid.UUID,
    key: str,
    base_url: str | None,
    *,
    as_json: bool,
) -> None:
    env = await operator_env(rt, tenant_id)
    shown = await said(webhooks.info(env, workflow_id, key, base_url=_base_url(rt, base_url)))
    if as_json:
        _say_json(console, shown)
        return
    _say_text(console, f"Live URL: {shown.live_url}")
    _say_text(console, f"Test URL: {shown.test_url}")
    _say_text(console, f"Secret: {shown.secret_hint or 'none yet'}.")


async def webhook_rotate(
    rt: CliRuntime,
    console: Console,
    tenant_id: uuid.UUID,
    workflow_id: uuid.UUID,
    key: str,
    *,
    overlap: str,
    secret: str | None,
    as_json: bool,
) -> None:
    """A new secret, shown once; the old one keeps working for the overlap."""
    env = await operator_env(rt, tenant_id)
    made = await said(
        webhooks.rotate(env, workflow_id, key, webhooks.Rotate(overlap=overlap, secret=secret))
    )
    if as_json:
        _say_json(console, made)
    else:
        _say_text(console, f"Secret (shown once): {made.secret}")


def _delivery_line(d: webhooks.DeliveryRow) -> _DeliveryLine:
    return _DeliveryLine(
        id=d.id,
        received_at=d.received_at.isoformat(),
        outcome=d.outcome,
        status=d.status,
        verified=d.verified,
        run=str(d.run.number) if d.run else "",
        reason=d.reason or "",
    )


async def webhook_deliveries(
    rt: CliRuntime,
    console: Console,
    tenant_id: uuid.UUID,
    workflow_id: uuid.UUID,
    key: str,
    *,
    as_json: bool,
) -> None:
    env = await operator_env(rt, tenant_id)
    found = await said(webhooks.deliveries(env, workflow_id, key))
    rows = [_delivery_line(d) for d in found]
    emit_rows(console, rows, columns=tuple(_DeliveryLine.model_fields), as_json=as_json)


async def webhook_replay(
    rt: CliRuntime,
    console: Console,
    tenant_id: uuid.UUID,
    workflow_id: uuid.UUID,
    key: str,
    delivery: str,
    *,
    as_account: uuid.UUID | None,
    as_json: bool,
) -> None:
    """Start a run from a stored delivery again, mapped by today's trigger."""
    env = await operator_env(rt, tenant_id, owner=as_account)
    again = await said(webhooks.replay(env, workflow_id, key, delivery))
    if as_json:
        _say_json(console, again)
    else:
        _say_text(console, f"Run {again.run.number if again.run else 'none'}: {again.outcome}.")


Workflow = Annotated[uuid.UUID, typer.Argument(help="The workflow's id.")]
RunId = Annotated[uuid.UUID, typer.Argument(help="The run's id.")]
Key = Annotated[str, typer.Argument(help="The webhook trigger's id in the workflow.")]
BaseUrl = Annotated[
    str | None, typer.Option("--base-url", help="The web app's address; default is its setting.")
]


def _ok(result: list[bool]) -> None:
    if result != [True]:
        raise typer.Exit(code=1)


@ops_app.command("update")
def update_command(
    workflow: Workflow,
    path: Annotated[Path, FILE_ARGUMENT],
    tenant: Tenant,
    set_: SetOption = None,
    as_: As = None,
    as_json: Json = False,
) -> None:
    """Replace the draft with a workflow file; exits 1 when it has errors."""
    held: list[bool] = []

    async def go(rt: CliRuntime, c: Console) -> None:
        held.append(
            await update_draft(
                rt, c, tenant, workflow, path, set_ or [], as_account=as_, as_json=as_json
            )
        )

    in_runtime(go)
    _ok(held)


@ops_app.command("validate")
def validate_command(
    workflow: Workflow,
    tenant: Tenant,
    path: Annotated[
        Path | None,
        typer.Option(
            "--file", exists=True, dir_okay=False, allow_dash=True, help="Check a file, or -."
        ),
    ] = None,
    set_: SetOption = None,
    as_: As = None,
    as_json: Json = False,
) -> None:
    """The draft's errors, warnings and grants; exits 1 when it has errors."""
    held: list[bool] = []

    async def go(rt: CliRuntime, c: Console) -> None:
        held.append(
            await validate_draft(
                rt, c, tenant, workflow, path, set_ or [], as_account=as_, as_json=as_json
            )
        )

    in_runtime(go)
    _ok(held)


@ops_app.command("publish")
def publish_command(
    workflow: Workflow,
    tenant: Tenant,
    note: Annotated[str, typer.Option("--note", help="What changed.")] = "",
    request: Annotated[
        bool, typer.Option("--request", help="Ask an admin to approve it instead.")
    ] = False,
    as_: As = None,
    as_json: Json = False,
) -> None:
    """Publish the draft as the next version; `--request` asks an admin when it needs one."""
    in_runtime(
        lambda rt, c: publish_draft(
            rt, c, tenant, workflow, note, request=request, as_account=as_, as_json=as_json
        )
    )


@ops_app.command("approve-publish")
def approve_publish_command(
    request: Annotated[uuid.UUID, typer.Argument(help="The request's id, from `inbox`.")],
    tenant: Tenant,
    comment: Annotated[str | None, typer.Option("--comment")] = None,
    as_json: Json = False,
) -> None:
    """Approve a publish request: its version goes live, with the grants it asked for."""
    in_runtime(
        lambda rt, c: decide_publish(
            rt, c, tenant, request, approve=True, comment=comment, as_json=as_json
        )
    )


@ops_app.command("deny-publish")
def deny_publish_command(
    request: Annotated[uuid.UUID, typer.Argument(help="The request's id, from `inbox`.")],
    tenant: Tenant,
    comment: Annotated[
        str | None, typer.Option("--comment", help="Why, if you like; the requester is told.")
    ] = None,
    as_json: Json = False,
) -> None:
    """Decline a publish request, with or without a comment."""
    in_runtime(
        lambda rt, c: decide_publish(
            rt, c, tenant, request, approve=False, comment=comment, as_json=as_json
        )
    )


@ops_app.command("start")
def start_command(
    workflow: Workflow,
    tenant: Tenant,
    input_: Annotated[
        list[str] | None, typer.Option("--input", help="A run input: name=value. Repeatable.")
    ] = None,
    test: Annotated[
        bool, typer.Option("--test", help="Test run the draft; nothing is written for real.")
    ] = False,
    follow: Annotated[bool, typer.Option("--follow", help="Then follow it to its end.")] = False,
    as_: As = None,
    as_json: Json = False,
) -> None:
    """Start a run of the live version, or a test run of the draft."""
    ended: list[str] = []

    async def go(rt: CliRuntime, c: Console) -> None:
        started = await start_workflow(
            rt, c, tenant, workflow, input_ or [], test=test, as_account=as_, as_json=as_json
        )
        if follow:
            ended.append(
                await follow_run(
                    rt,
                    c,
                    tenant,
                    uuid.UUID(started.id),
                    interval=2,
                    as_account=as_,
                    as_json=as_json,
                )
            )

    in_runtime(go)
    if ended and ended[0] != _GOOD:
        raise typer.Exit(code=1)


@ops_app.command("show-run")
def show_run_command(
    run: RunId,
    tenant: Tenant,
    as_: As = None,
    as_json: Json = False,
    outputs: Annotated[
        bool, typer.Option("--outputs", help="Each step's input and output, as JSON.")
    ] = False,
) -> None:
    """A run's status, cost, failure and steps."""
    in_runtime(
        lambda rt, c: show_run(rt, c, tenant, run, as_account=as_, as_json=as_json, outputs=outputs)
    )


@ops_app.command("events")
def events_command(
    run: RunId,
    tenant: Tenant,
    after: Annotated[int, typer.Option("--after", min=0, help="Only rows after this seq.")] = 0,
    as_: As = None,
    as_json: Json = False,
) -> None:
    """A run's ledger rows."""
    in_runtime(
        lambda rt, c: list_events(rt, c, tenant, run, after, as_account=as_, as_json=as_json)
    )


@ops_app.command("follow")
def follow_command(
    run: RunId,
    tenant: Tenant,
    interval: Annotated[float, typer.Option(min=0.5, help="Seconds between checks.")] = 2,
    as_: As = None,
    as_json: Json = False,
) -> None:
    """Print a run's ledger as it grows until the run ends; exits 1 unless it succeeded."""
    ended: list[str] = []

    async def go(rt: CliRuntime, c: Console) -> None:
        ended.append(
            await follow_run(rt, c, tenant, run, interval=interval, as_account=as_, as_json=as_json)
        )

    in_runtime(go)
    if ended != [_GOOD]:
        raise typer.Exit(code=1)


@ops_app.command("fork")
def fork_command(
    run: RunId,
    tenant: Tenant,
    step: Annotated[
        str | None, typer.Option("--step", help="Start here, keeping the steps before it.")
    ] = None,
    as_: As = None,
    as_json: Json = False,
) -> None:
    """Run again, or from a step with the finished steps before it reused."""
    in_runtime(lambda rt, c: fork_run(rt, c, tenant, run, step, as_account=as_, as_json=as_json))


@ops_app.command("inbox")
def inbox_command(
    tenant: Tenant,
    all_: Annotated[bool, typer.Option("--all", help="Also those decided this week.")] = False,
    as_: As = None,
    as_json: Json = False,
) -> None:
    """Open asks the caller may answer, and publish requests when it is an admin."""
    in_runtime(
        lambda rt, c: list_inbox(
            rt, c, tenant, include_decided=all_, as_account=as_, as_json=as_json
        )
    )


@ops_app.command("answer")
def answer_command(
    item: Annotated[uuid.UUID, typer.Argument(help="The ask's id, from `inbox`.")],
    tenant: Tenant,
    reject: Annotated[bool, typer.Option("--reject", help="Reject instead of approve.")] = False,
    route: Annotated[str | None, typer.Option("--route", help="A named answer.")] = None,
    comment: Annotated[str | None, typer.Option("--comment")] = None,
    value: Annotated[
        list[str] | None, typer.Option("--value", help="A form field: name=value. Repeatable.")
    ] = None,
    select: Annotated[
        list[str] | None, typer.Option("--select", help="A proposal to send; repeatable.")
    ] = None,
    as_: As = None,
    as_json: Json = False,
) -> None:
    """Answer an ask as the member it is for (`--as`): approve, reject, or send form values."""
    in_runtime(
        lambda rt, c: answer_item(
            rt,
            c,
            tenant,
            item,
            value or [],
            route=route,
            reject=reject,
            comment=comment,
            selected=select or [],
            as_account=as_,
            as_json=as_json,
        )
    )


@webhook_app.command("show")
def webhook_show_command(
    workflow: Workflow, key: Key, tenant: Tenant, base_url: BaseUrl = None, as_json: Json = False
) -> None:
    """The webhook's live and test URLs and its secret's hint."""
    in_runtime(lambda rt, c: webhook_info(rt, c, tenant, workflow, key, base_url, as_json=as_json))


@webhook_app.command("rotate")
def webhook_rotate_command(
    workflow: Workflow,
    key: Key,
    tenant: Tenant,
    overlap: Annotated[
        str, typer.Option(help="How long the old secret works: none, 1h, 24h, 7d.")
    ] = "24h",
    secret: Annotated[
        str | None, typer.Option(help="A secret the sender made; default is a new one.")
    ] = None,
    as_json: Json = False,
) -> None:
    """Make a new secret and show it once."""
    in_runtime(
        lambda rt, c: webhook_rotate(
            rt, c, tenant, workflow, key, overlap=overlap, secret=secret, as_json=as_json
        )
    )


@webhook_app.command("deliveries")
def webhook_deliveries_command(
    workflow: Workflow, key: Key, tenant: Tenant, as_json: Json = False
) -> None:
    """The webhook's recent deliveries and what each did."""
    in_runtime(lambda rt, c: webhook_deliveries(rt, c, tenant, workflow, key, as_json=as_json))


@webhook_app.command("replay")
def webhook_replay_command(
    workflow: Workflow,
    key: Key,
    delivery: Annotated[str, typer.Argument(help="A delivery's id, from `deliveries`.")],
    tenant: Tenant,
    as_: As = None,
    as_json: Json = False,
) -> None:
    """Start a run from a stored delivery again."""
    in_runtime(
        lambda rt, c: webhook_replay(
            rt, c, tenant, workflow, key, delivery, as_account=as_, as_json=as_json
        )
    )
