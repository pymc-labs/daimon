"""Cases about how a turn runs: steering, limits and parallel workers."""

from __future__ import annotations

import asyncio
from decimal import Decimal
from uuid import uuid4

import httpx
from pydantic import JsonValue

from mux.drivers.selfhosted.wire import (
    OPEN_EVENT_TYPES,
    Event,
    SteerRequest,
    SteerResponse,
    TextPart,
    TurnRequest,
)

from ..fake_model_server import Step, Usage, call_tool, say
from .cases_input import output_of
from .target import CaseContext, SkipCase, check, text_of


def steer_of(text: str) -> SteerRequest:
    return SteerRequest(input_id=f"in-{uuid4().hex[:10]}", input=[TextPart(text=text)])


def steer_state(response: httpx.Response, *, expect: int = 202) -> str:
    check(response.status_code == expect, f"steer answered {response.status_code}: {response.text}")
    return SteerResponse.model_validate(response.json()).state


def ended_data(events: list[Event]) -> dict[str, JsonValue]:
    return dict(events[-1].data)


async def billed_by_estimate(ctx: CaseContext, start: Event) -> None:
    """An unfinished request whose start recorded ``estimated_input_tokens`` is billed: once, by
    that estimate, or by it and then one measured record where the fake gateway holds generations
    to look up. The usage may land after ``turn_ended``, so it is awaited."""
    sent, request_id = start.data.get("estimated_input_tokens"), start.data["request_id"]
    if sent is None:
        return

    def billed(events: list[Event]) -> list[dict[str, JsonValue]]:
        return [e.data for e in events if e.type == "usage" and e.data["request_id"] == request_id]

    events = await ctx.client.wait_for(
        ctx.session_id, start.turn_id, lambda seen: bool(billed(seen)), what="the estimate"
    )
    first, *rest = usage = billed(events)
    check(
        first.get("estimated") is True and first["input_tokens"] == sent,
        f"not billed by its estimate of {sent} input tokens: {usage}",
    )
    lookup = bool(ctx.target.model.generations) and len(rest) == 1
    check(
        not rest or (lookup and rest[0].get("estimated") is not True),
        f"billed more than its estimate: {usage}",
    )


async def start_slow_turn(
    ctx: CaseContext, seconds: int, *more: Step, open_events: bool = False
) -> TurnRequest:
    """A turn whose first step is a bash call that runs for ``seconds``, then ``more``, then a
    reply; steering lands in the first call."""
    ctx.script(
        call_tool(ctx.tool("bash"), {"command": f"sleep {seconds}"}, call_id="slow"),
        *more,
        say("finished"),
    )
    request = ctx.turn_request("work", open_events=open_events)
    await ctx.start(request)
    await ctx.client.wait_event(ctx.session_id, request.turn_id, "tool_use")
    await asyncio.sleep(0.3)
    return request


async def steer(ctx: CaseContext) -> None:
    """Input sent to a running turn reaches the model on its next request, once: that request
    carries it once, and the one after it only as the history it already is."""
    listed = "open_events" in (await ctx.client.health()).capabilities
    marker = f"STEER-MARKER-{uuid4().hex}"
    then = call_tool(ctx.tool("bash"), {"command": "true"}, call_id="then")
    request = await start_slow_turn(ctx, 2, then, open_events=listed)
    note = steer_of(marker)
    first = await ctx.client.steer(request.turn_id, note)
    check(steer_state(first) in {"queued", "delivered"}, f"unexpected state {first.text}")
    events = await ctx.client.wait_ended(ctx.session_id, request.turn_id)
    check(ended_data(events)["outcome"] == "completed", f"ended {ended_data(events)}")
    requests = ctx.model_requests()
    check(len(requests) == 3, f"expected three model requests, got {len(requests)}")
    seen = [text_of(sent.body).count(marker) for sent in requests]
    check(seen == [0, 1, 1], f"the input appeared {seen} times in the three requests")
    check(steer_state(await ctx.client.steer(request.turn_id, note)) == "delivered", "state")
    check(len(ctx.model_requests()) == 3, "a repeated input reached the model")
    if listed:
        starts = [e for e in events if e.type == "model_request_started"]
        taken = [e for e in events if e.type == "user_input"]
        check([e.data["input_id"] for e in taken] == [note.input_id], f"user_input events {taken}")
        check(starts[0].seq < taken[0].seq < starts[1].seq, "user_input is not before request 2")

    different = SteerRequest(input_id=note.input_id, input=[TextPart(text="another body")])
    clash = await ctx.client.steer(request.turn_id, different)
    check(clash.status_code == 409, f"same id, other body answered {clash.status_code}")
    late = await ctx.client.steer(request.turn_id, steer_of("too late"))
    check(late.status_code == 409, f"a new input after the end answered {late.status_code}")
    missing = await ctx.client.steer(
        f"no-such-{uuid4().hex[:6]}", steer_of("nobody"), session_id=ctx.session_id
    )
    check(missing.status_code == 404, f"an unknown turn answered {missing.status_code}")


async def steer_undelivered(ctx: CaseContext) -> None:
    """Input still queued when the turn is cancelled is reported, not dropped."""
    request = await start_slow_turn(ctx, 30)
    note = steer_of("never read")
    check(steer_state(await ctx.client.steer(request.turn_id, note)) == "queued", "not queued")
    check(await ctx.client.cancelled(request.turn_id), "cancel reported nothing to cancel")
    events = await ctx.client.wait_ended(ctx.session_id, request.turn_id)
    ended = ended_data(events)
    check(ended["outcome"] == "interrupted", f"ended {ended}")
    check(ended.get("undelivered_inputs") == [note.input_id], f"undelivered {ended}")
    check(len(ctx.model_requests()) == 1, "cancel triggered another model request")
    check(
        steer_state(await ctx.client.steer(request.turn_id, note)) == "undelivered",
        "a repeat after the end did not report undelivered",
    )


async def steer_restart(ctx: CaseContext) -> None:
    """Input queued when the harness restarts is reported as undelivered."""
    if ctx.target.restart is None:
        raise SkipCase("no restart hook supplied by the caller")
    request = await start_slow_turn(ctx, 30)
    note = steer_of("lost in the restart")
    check(steer_state(await ctx.client.steer(request.turn_id, note)) == "queued", "not queued")
    new_url = await ctx.target.restart()
    if new_url:
        ctx.target.base_url = ctx.client.base_url = new_url
    events = await ctx.client.wait_ended(ctx.session_id, request.turn_id)
    ended = ended_data(events)
    check(ended["outcome"] == "interrupted" and ended.get("reason") == "restart", f"ended {ended}")
    check(ended.get("undelivered_inputs") == [note.input_id], f"undelivered {ended}")
    check(len(ctx.model_requests()) == 1, "the model was called again after the restart")
    state = steer_state(await ctx.client.steer(request.turn_id, note))
    check(state == "undelivered", f"after the restart the input read as {state}")


async def deadline(ctx: CaseContext) -> None:
    """A turn past its deadline ends as interrupted, and the unfinished request is reported:
    ``usage_unavailable``, then at most its estimate (surely when its start recorded one), never
    a measured usage."""
    ctx.script(say("never delivered", delay_s=60))
    expire = ctx.target.expire_turn_deadline
    # Some loops start a fresh controller on every turn. With a controlled timer, allow
    # normal startup and check and expire the timer once the fake provider has the request.
    # Use a non-default duration so the check can catch a timer that ignores the request.
    request = ctx.turn_request(deadline_s=45 if expire else 2)
    await ctx.start(request)
    if expire is not None:
        await ctx.wait_for_model_requests(1)
        await expire(ctx.client, request.turn_id)
    events = await ctx.client.wait_ended(ctx.session_id, request.turn_id)
    ended = ended_data(events)
    check(ended["outcome"] == "interrupted" and ended.get("reason") == "deadline", f"ended {ended}")
    starts = [e for e in events if e.type == "model_request_started"]
    check(len(starts) == 1, f"expected one model request before the deadline, got {len(starts)}")
    [start] = starts
    lost = [e for e in events if e.type == "error" and e.data.get("kind") == "usage_unavailable"]
    check(len(lost) == 1, f"expected one usage_unavailable error, got {len(lost)}")
    check(lost[0].data.get("request_id") == start.data["request_id"], "error names another request")
    usage = [e for e in events if e.type == "usage"]
    check(
        len(usage) <= 1
        and all(
            e.data.get("estimated") is True and e.data["request_id"] == start.data["request_id"]
            for e in usage
        ),
        f"an unfinished request has a measured or second usage: {[e.data for e in usage]}",
    )
    await billed_by_estimate(ctx, start)


async def command_limit(ctx: CaseContext) -> None:
    """A command stops at the turn's command limit and leaves no process behind."""
    n = uuid4().int % 10**9
    sleep = f"sleep 30.{n}"  # a duration no other process runs
    look = f"grep -ls '[3]0.{n}' /proc/[0-9]*/cmdline; echo looked"  # never matches itself
    bash = ctx.tool("bash")
    ctx.script(
        call_tool(bash, {"command": f"{sleep} & {sleep}"}, call_id="long"),
        call_tool(bash, {"command": look}, call_id="look"),
        say("done"),
    )
    started = asyncio.get_running_loop().time()
    run = await ctx.run_turn(ctx.turn_request(command_s=1))
    took = asyncio.get_running_loop().time() - started
    check(run.outcome == "completed", f"ended {ended_data(run.events)}")
    check(took < 20, f"the turn took {took:.0f} s: the command ran past its limit")
    check(
        ctx.tool_result(run.events, "long").data["is_error"] is True,
        "the stopped call is not an error",
    )
    left = output_of(ctx, run.events, "look")
    check("looked" in left and "cmdline" not in left, f"a process outlived its call: {left}")


async def budget(ctx: CaseContext) -> None:
    """A turn stops once the provider-reported cost passes its limit."""
    reported = [p for p in ctx.providers() if p.price == "reported"]
    if not reported:
        raise SkipCase("no provider of the target reports a cost")
    for provider in reported:
        model = ctx.qualified(provider)
        spend = Usage(input_tokens=10, output_tokens=5, cost=Decimal("0.5"))
        bash = ctx.tool("bash")
        ctx.script(
            call_tool(bash, {"command": "true"}, usage=spend), say("past the limit", usage=spend)
        )
        start = len(ctx.model_requests())
        run = await ctx.run_turn(ctx.turn_request(model=model, max_cost_usd="0.25"))
        ended = ended_data(run.events)
        check(
            ended["outcome"] == "interrupted" and ended.get("reason") == "budget",
            f"{provider.id}: ended {ended}",
        )
        used = len(ctx.model_requests()) - start
        check(used == 1, f"{provider.id}: {used} model requests ran past the limit")

        ctx.script(call_tool(bash, {"command": "true"}, usage=spend), say("within", usage=spend))
        control = await ctx.run_turn(ctx.turn_request(model=model, max_cost_usd="100"))
        check(
            control.outcome == "completed", f"{provider.id}: a high limit ended {control.outcome}"
        )


async def workers(ctx: CaseContext) -> None:
    """``delegate`` runs each task as a worker thread, two at once, and returns the answers to
    the main one. Each worker's answer is scripted by its task, as they may ask in any order.
    Each turn's tasks are new: the next turn's main request carries the last one's as history."""
    opened = "open_events" in (await ctx.client.health()).capabilities
    delegate = ctx.tool("delegate")
    for open_events in (True, False) if opened else (False,):
        tag = uuid4().hex[:8]
        first, second = f"ANSWER-ONE-{tag}", f"ANSWER-TWO-{tag}"
        tasks = [f"look into the first thing {tag}", f"look into the second thing {tag}"]
        ctx.script(
            call_tool(delegate, {"tasks": tasks}, call_id="fan-out"),
            say(first, when=tasks[0]),
            say(second, when=tasks[1]),
            say("both are in"),
        )
        request = ctx.turn_request("split it", workers={"max_parallel": 2}, open_events=open_events)
        start = len(ctx.model_requests())
        run = await ctx.run_turn(request)
        check(run.outcome == "completed", f"outcome {run.outcome}")
        requests = ctx.model_requests()[start:]
        check(len(requests) == 4, f"expected four model requests, got {len(requests)}")
        check(delegate in requests[0].tool_names, "delegate was not offered with workers")
        answers = output_of(ctx, run.events, "fan-out")
        check(first in answers and second in answers, f"delegate result lacks answers: {answers}")
        threads = {e.thread_id for e in run.events if e.thread_id}
        check(len(threads) == 2, f"worker events carry thread ids {threads}")
        by_thread = sorted(e.thread_id or "" for e in run.of("usage"))
        check(by_thread == ["", "", *sorted(threads)], f"usage by thread {by_thread}")
        opens = [e for e in run.events if e.type in OPEN_EVENT_TYPES]
        if not open_events:
            check(not opens, f"open events without asking: {[e.type for e in opens]}")
            continue
        started = {str(e.data["thread_id"]): e for e in run.of("thread_started")}
        ended = {str(e.data["thread_id"]): e for e in run.of("thread_ended")}
        check(set(started) == set(ended) == threads, f"threads {sorted(started)}")
        check(all(e.data["title"] for e in started.values()), "a worker thread has no title")
        check(all(e.data["outcome"] == "completed" for e in ended.values()), "a worker failed")

    plain = ctx.turn_request("no workers")
    ctx.script(say("alone"))
    await ctx.run_turn(plain)
    offered = ctx.model_requests()[-1].tool_names
    check(delegate not in offered, f"delegate was offered to a turn without workers: {offered}")
