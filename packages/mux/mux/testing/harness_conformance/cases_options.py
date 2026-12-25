"""Cases about what a turn can ask for: capabilities, models, cost, effort and search."""

from __future__ import annotations

import base64
from collections.abc import Awaitable, Callable
from decimal import Decimal
from functools import partial
from uuid import uuid4

import httpx
from pydantic import JsonValue

from mux.drivers.selfhosted.wire import (
    CAPABILITIES,
    ActionRequest,
    CompleteRequest,
    FilePart,
    Repository,
    SteerRequest,
    TextPart,
    TurnRequest,
)

from ..fake_model_server import RecordedRequest, Usage, call_tool, say
from ..fake_model_server.script import as_dict, as_list
from .target import CaseContext, check, text_of

NEW_TURN_FIELDS = {"effort", "repositories", "secrets", "web_search", "workers"}


def refused_as_unsupported(response: httpx.Response) -> bool:
    """A 404 or 422 naming ``unsupported_capability``, the answer to a field the harness lacks."""
    if response.status_code not in {404, 422}:
        return False
    body: object = response.json() if response.content else None
    return as_dict(body).get("detail") == "unsupported_capability"


async def _turn_probe(ctx: CaseContext, request: TurnRequest) -> httpx.Response:
    ctx.script(say("ok"))
    response = await ctx.client.submit(request)
    if response.status_code == 202:
        await ctx.client.wait_ended(ctx.session_id, request.turn_id)
    return response


async def capabilities(ctx: CaseContext) -> None:
    """Every capability the harness lists accepts its field; every one it omits refuses it.

    Accepted means the answer the protocol gives a request it serves: 202 for a turn, 404
    for a steer of a turn it does not know, 422 ``unknown_model`` for a model it does not
    know (the ``providers`` and ``complete`` probes name one), 200 for a session's working
    files."""
    listed = set((await ctx.client.health()).capabilities)
    part = FilePart(
        media_type="text/plain", filename="probe.txt", data_b64=base64.b64encode(b"x").decode()
    )
    unknown_model = "no-such-provider/model"
    repository = Repository(url="https://127.0.0.1:9/owner/name", path="owner/name")
    turns = {
        "effort": ctx.turn_request(effort="low"),
        "file_parts": ctx.turn_request(files=[part]),
        "video": ctx.turn_request(
            files=[
                part.model_copy(
                    update={"media_type": "video/mp4", "filename": "probe.mp4", "watch": True}
                )
            ]
        ),
        "keys_file": ctx.turn_request(secrets={"keys_file": "PROBE_KEY=probe-value-1234\n"}),
        "repositories": ctx.turn_request(repositories=[repository.model_dump()]),
        "web_search": ctx.turn_request(web_search=True),
        "workers": ctx.turn_request(workers={"max_parallel": 1}),
        "open_events": ctx.turn_request(open_events=True),
        "cost_limit": ctx.turn_request(max_cost_usd="1"),
        "command_limit": ctx.turn_request(command_s=30),
        "search_tools": ctx.turn_request(tool_policy={"glob": "auto"}),
        "providers": ctx.turn_request(model=unknown_model),
        "allowed_hosts": ctx.turn_request(allowed_hosts=[]),
        "zero_retention": ctx.turn_request(zero_retention=True),
    }
    probes: dict[str, Callable[[], Awaitable[httpx.Response]]] = {
        name: partial(_turn_probe, ctx, request) for name, request in turns.items()
    }
    probes["steer"] = lambda: ctx.client.steer(
        "no-such-turn",
        SteerRequest(input_id="probe", input=[TextPart(text="probe")]),
        session_id=ctx.session_id,
    )
    probes["deny_message"] = lambda: ctx.client.act(
        "no-such-turn", ActionRequest(action_id="probe", decision="deny", message="probe")
    )
    probes["complete"] = lambda: ctx.client.complete(
        CompleteRequest(
            request_id=f"probe-{uuid4().hex[:8]}", model=unknown_model, prompt="x", max_tokens=8
        )
    )
    probes["workspace"] = lambda: ctx.client.request(
        "GET", f"/v0/sessions/{ctx.session_id}/workspace"
    )
    probes["delete_session"] = lambda: ctx.client.request(
        "POST", f"/v0/sessions/{ctx.session_id}-unused/delete", json={}
    )
    check(
        set(probes) == set(CAPABILITIES),
        f"the kit has no probe for {sorted(set(CAPABILITIES) ^ set(probes))}",
    )
    served = {
        "steer": (404, None),
        "deny_message": (404, None),
        "providers": (422, "unknown_model"),
    }
    served["complete"] = served["providers"]
    served["workspace"] = served["delete_session"] = (200, None)
    for name, send in probes.items():
        response = await send()
        if name in listed:
            status, detail = served.get(name, (202, None))
            body: object = response.json() if response.content else None
            check(
                response.status_code == status
                and (detail is None or as_dict(body).get("detail") == detail),
                f"{name} is listed, but its probe answered {response.status_code} "
                f"{response.text}, not {status} {detail or ''}",
            )
        else:
            check(
                refused_as_unsupported(response)
                or (name == "delete_session" and response.status_code == 404),
                f"{name} is not listed, but its field answered {response.status_code} "
                f"{response.text} instead of 422 unsupported_capability",
            )
    models = await ctx.client.models()
    check(
        refused_as_unsupported(models) == ("providers" not in listed),
        f"GET /v0/models answered {models.status_code} with providers "
        f"{'listed' if 'providers' in listed else 'not listed'}",
    )

    plain = ctx.turn_request()
    sent = plain.model_dump(mode="json")
    check(not NEW_TURN_FIELDS & sent.keys(), "a default turn carries a field a harness may lack")
    check(
        as_dict(sent["limits"]).keys() == {"max_tool_calls", "deadline_s"},
        "a default turn carries a cost or command limit",
    )
    ctx.script(say("old shape"))
    check((await ctx.run_turn(plain)).outcome == "completed", "an old-shape turn did not complete")


async def qualified_model(ctx: CaseContext) -> None:
    """``<provider>/<model>`` reaches that provider's endpoint with the bare model name."""
    providers = ctx.providers()
    for provider in providers:
        model = ctx.qualified(provider)
        start = len(ctx.model_requests())
        ctx.script(say("qualified"))
        run = await ctx.run_turn(ctx.turn_request(model=model))
        check(run.outcome == "completed", f"{model}: outcome {run.outcome}")
        [seen] = ctx.model_requests()[start:]
        check(
            seen.body.get("model") == ctx.conversation,
            f"{model} reached the fake as {seen.body.get('model')!r}, not {ctx.conversation!r}",
        )
        named = [e.data["model"] for e in run.of("model_request_started") + run.of("usage")]
        check(named == [model, model], f"events name the model {named}, not {model!r}")
    seen_before = len(ctx.model_requests())
    for refused in ("no-such-provider/m", f"{providers[0].id}/"):
        response = await ctx.client.submit(ctx.turn_request(model=refused))
        check(response.status_code == 422, f"{refused!r} answered {response.status_code}")
    check(len(ctx.model_requests()) == seen_before, "a refused model reached the fake")


async def usage_cost(ctx: CaseContext) -> None:
    """Cost, cache writes, searches, upstream provider and generation id arrive as reported."""
    for provider in ctx.providers():
        generation = f"gen-{uuid4().hex[:12]}"
        reported = Usage(
            input_tokens=120,
            cached_input_tokens=20,
            output_tokens=9,
            reasoning_tokens=2,
            cost=Decimal("0.0123456789"),
            cache_write_tokens=30,
            web_search_requests=2,
            provider="Upstream Co",
            id=generation,
        )
        start = len(ctx.model_requests())
        ctx.script(
            call_tool(ctx.tool("bash"), {"command": "true"}, usage=reported),
            say("done", usage=Usage(input_tokens=50, output_tokens=4)),
        )
        run = await ctx.run_turn(ctx.turn_request(model=ctx.qualified(provider)))
        check(run.outcome == "completed", f"{provider.id}: outcome {run.outcome}")
        api = ctx.model_requests()[start].api
        first, second = (e.data for e in run.of("usage"))
        where = f"{provider.id} ({api})"
        counts = (first["input_tokens"], first["cached_input_tokens"], first["output_tokens"])
        check(counts == (120, 20, 9), f"{where}: counts {counts}")
        reasoning = 0 if api == "anthropic_messages" else 2
        check(first["reasoning_tokens"] == reasoning, f"{where}: reasoning {first}")
        check(first.get("cache_write_tokens") == 30, f"{where}: cache writes {first}")
        check(first.get("web_searches") == 2, f"{where}: searches {first}")
        check(first.get("upstream_provider") == "Upstream Co", f"{where}: upstream {first}")
        check(first.get("generation_id") == generation, f"{where}: generation id {first}")
        check(not second.get("web_searches"), f"{where}: searches without any {second}")
        unreported = 0 if api == "anthropic_messages" else None
        check(
            second.get("cache_write_tokens") == unreported,
            f"{where}: an unreported cache write read as {second.get('cache_write_tokens')!r}",
        )
        if provider.price == "reported":
            check(
                first.get("cost_usd") == "0.0123456789", f"{where}: cost {first.get('cost_usd')!r}"
            )
            check(
                second.get("cost_usd") is None,
                f"{where}: a response without a cost read as {second.get('cost_usd')!r}",
            )
        elif provider.price == "free":
            costs = [first.get("cost_usd"), second.get("cost_usd")]
            check(costs == ["0", "0"], f"{where}: a free provider reported {costs}")


def reasoning_of(request: RecordedRequest) -> JsonValue:
    """Where a request carries its reasoning effort, on each API style."""
    body = request.body
    if request.api == "responses":
        return body.get("reasoning")
    if request.api == "chat_completions":
        return body.get("reasoning_effort") or body.get("reasoning")
    return body.get("thinking") or body.get("output_config")


async def effort(ctx: CaseContext) -> None:
    """The model sees the effort asked for, in the field its API uses, and differently per level."""
    for provider in ctx.providers():
        seen: dict[str, tuple[str, JsonValue]] = {}
        for level in ("low", "high"):
            start = len(ctx.model_requests())
            ctx.script(say(level))
            run = await ctx.run_turn(ctx.turn_request(model=ctx.qualified(provider), effort=level))
            check(run.outcome == "completed", f"{provider.id} {level}: outcome {run.outcome}")
            request = ctx.model_requests()[start]
            seen[level] = (request.api, reasoning_of(request))
        where = f"{provider.id} ({seen['low'][0]})"
        check(all(value for _, value in seen.values()), f"{where}: the fake saw no effort {seen}")
        check(seen["low"][1] != seen["high"][1], f"{where}: low and high look alike {seen}")
        if seen["low"][0] != "anthropic_messages":
            for level, (_, value) in seen.items():
                check(level in str(value), f"{where}: {level} sent as {value!r}")


async def web_search(ctx: CaseContext) -> None:
    """The provider's search tool is appended once, searches are counted, and a provider
    without one refuses the turn."""
    for provider in ctx.providers():
        model = ctx.qualified(provider)
        if provider.web_search_tool is None:
            start = len(ctx.model_requests())
            refused = await ctx.client.submit(ctx.turn_request(model=model, web_search=True))
            check(
                refused.status_code == 422,
                f"{provider.id}: no tool, answered {refused.status_code}",
            )
            check(
                len(ctx.model_requests()) == start, f"{provider.id}: a refused turn used the model"
            )
            continue
        tool = dict(provider.web_search_tool)
        start = len(ctx.model_requests())
        ctx.script(say("without"), say("with", usage=Usage(web_search_requests=2)))
        await ctx.run_turn(ctx.turn_request(model=model))
        run = await ctx.run_turn(ctx.turn_request(model=model, web_search=True))
        plain, searched = ctx.model_requests()[start : start + 2]
        offered = [t for t in as_list(searched.body.get("tools")) if t == tool]
        check(len(offered) == 1, f"{provider.id}: the search tool was sent {len(offered)} times")
        check(tool not in as_list(plain.body.get("tools")), f"{provider.id}: sent unasked")
        [usage] = run.of("usage")
        check(usage.data.get("web_searches") == 2, f"{provider.id}: searches {usage.data}")
        check(not run.of("tool_use"), f"{provider.id}: a search read as a tool call")


async def zero_retention(ctx: CaseContext) -> None:
    """The provider's fields go on every model request of a turn that asks, and on no other; a
    provider without them refuses the turn."""
    for provider in ctx.providers():
        model = ctx.qualified(provider)
        start = len(ctx.model_requests())
        asking = ctx.turn_request(model=model, zero_retention=True)
        if provider.zero_retention is None:
            refused = await ctx.client.submit(asking)
            check(refused.status_code == 422, f"{provider.id}: answered {refused.status_code}")
            check(len(ctx.model_requests()) == start, f"{provider.id}: refused, but it was sent")
            continue
        ctx.script(say("plain"), call_tool(ctx.tool("bash"), {"command": "true"}), say("done"))
        await ctx.run_turn(ctx.turn_request(model=model))
        await ctx.run_turn(asking)
        plain, *asked = ctx.model_requests()[start:]
        for name, value in provider.zero_retention.items():
            check(name not in plain.body, f"{provider.id}: {name} sent unasked")
            check(
                len(asked) == 2 and all(request.body.get(name) == value for request in asked),
                f"{provider.id}: {name} was {[request.body.get(name) for request in asked]}",
            )


async def allowed_hosts(ctx: CaseContext) -> None:
    """A tool's connection to a host the turn does not name is refused by the turn's own rule,
    before the harness looks the name up."""
    script = (
        "import os, socket, urllib.parse as u; "
        "p = u.urlsplit(os.environ['HTTPS_PROXY']); "
        "s = socket.create_connection((p.hostname, p.port), 5); "
        "s.sendall(b'CONNECT other.example:443 HTTP/1.1\\r\\n\\r\\n'); "
        "print(s.makefile('rb').read().decode())"
    )
    for hosts, ruled in ((["named.example"], True), ([], True), (None, False)):
        ctx.script(
            call_tool(ctx.tool("bash"), {"command": f'python3 -c "{script}"'}, call_id="reach"),
            say("ok"),
        )
        # `None` is left out of what is sent, so the harness sees no rule at all.
        run = await ctx.run_turn(ctx.turn_request(allowed_hosts=hosts))
        output = text_of(ctx.tool_result(run.events, "reach").data["output"])
        check("403" in output, f"allowed_hosts {hosts}: a made-up host answered {output}")
        check(("host not allowed" in output) == ruled, f"allowed_hosts {hosts}: {output}")
