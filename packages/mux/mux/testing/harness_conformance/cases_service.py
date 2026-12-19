"""Cases about the harness's own service routes: the model list and one-off completions."""

from __future__ import annotations

import asyncio
from decimal import Decimal
from uuid import uuid4

from mux.drivers.selfhosted.wire import CompleteRequest, CompleteResponse, ModelsResponse

from ..fake_model_server import Usage, say
from .target import CaseContext, SkipCase, check


async def models(ctx: CaseContext) -> None:
    """``GET /v0/models`` lists qualified ids for every provider, to authenticated callers."""
    anonymous = await ctx.client.request("GET", "/v0/models", authenticated=False)
    check(
        anonymous.status_code in {401, 403},
        f"unauthenticated list answered {anonymous.status_code}",
    )
    response = await ctx.client.models()
    check(response.status_code == 200, f"GET /v0/models answered {response.status_code}")
    listing = ModelsResponse.model_validate(response.json())
    check(bool(listing.models), "the model list is empty")
    for entry in listing.models:
        check(
            entry.id.startswith(f"{entry.provider}/") and len(entry.id) > len(entry.provider) + 1,
            f"{entry.id!r} is not qualified by its provider {entry.provider!r}",
        )
        if entry.price is not None and entry.price.source == "free":
            check(not entry.price.input, f"{entry.id}: a free model has an input price")
    listed = {entry.provider for entry in listing.models}
    missing = {provider.id for provider in ctx.target.providers} - listed
    check(not missing, f"providers missing from the list: {sorted(missing)}")


async def listing_when(ctx: CaseContext, stale: bool) -> ModelsResponse:
    """The model list once it reads ``stale`` or not. A harness refreshes in the background, so
    the first read after the cache expires may still show the old state."""
    try:
        async with asyncio.timeout(ctx.target.timeout_s):
            while True:
                listing = ModelsResponse.model_validate((await ctx.client.models()).json())
                if listing.stale == stale:
                    return listing
                await asyncio.sleep(ctx.target.models_ttl_s / 2)
    except TimeoutError:
        raise AssertionError(f"the list never read {'stale' if stale else 'fresh'}") from None


async def models_stale(ctx: CaseContext) -> None:
    """A failed refresh serves the cached list, marked stale, and recovers."""
    if ctx.target.fail_listing is None or not ctx.target.models_ttl_s:
        raise SkipCase("the target cannot break the provider's model list")
    fresh = ModelsResponse.model_validate((await ctx.client.models()).json())
    check(not fresh.stale, "the first list is stale")
    await ctx.target.fail_listing(True)
    try:
        await asyncio.sleep(ctx.target.models_ttl_s + 0.3)
        broken = await listing_when(ctx, True)
    finally:
        await ctx.target.fail_listing(False)
    check([m.id for m in broken.models] == [m.id for m in fresh.models], "the stale list changed")
    await listing_when(ctx, False)


def complete_request(model: str, **options: object) -> CompleteRequest:
    return CompleteRequest.model_validate(
        {
            "request_id": f"complete-{uuid4().hex[:12]}",
            "model": model,
            "system": "You are a conformance test agent.",
            "prompt": "say hello",
            "max_tokens": 64,
            **options,
        }
    )


async def complete(ctx: CaseContext) -> None:
    """``POST /v0/complete`` is one metered request, answered once per request id."""
    for provider in ctx.providers():
        where = provider.id
        model = ctx.qualified(provider)
        spend = Usage(input_tokens=12, output_tokens=3, cost=Decimal("0.0042"))
        ctx.script(say("hello back", usage=spend))
        start = len(ctx.model_requests())
        request = complete_request(model)
        response = await ctx.client.complete(request)
        check(response.status_code == 200, f"{where}: answered {response.status_code}")
        done = CompleteResponse.model_validate(response.json())
        check(done.state == "completed" and done.text == "hello back", f"{where}: {done}")
        usage = done.usage
        if usage is None:
            raise AssertionError(f"{where}: a completed request has no usage")
        check(usage.model == model, f"{where}: usage names {usage.model!r}")
        check(usage.request_id == request.request_id, f"{where}: usage names another id")
        check((usage.input_tokens, usage.output_tokens) == (12, 3), f"{where}: usage {usage}")
        if provider.price == "reported":
            check(usage.cost_usd == "0.0042", f"{where}: cost {usage.cost_usd!r}")
        check(len(ctx.model_requests()) == start + 1, f"{where}: not one model request")

        again = await ctx.client.complete(request)
        check(again.status_code == 200 and again.json() == response.json(), f"{where}: repeat")
        check(len(ctx.model_requests()) == start + 1, f"{where}: a repeat called the model")
        clash = await ctx.client.complete(request.model_copy(update={"prompt": "something else"}))
        check(clash.status_code == 409, f"{where}: other body answered {clash.status_code}")
        fetched = await ctx.client.complete_state(request.request_id)
        check(
            fetched.status_code == 200 and fetched.json() == response.json(),
            f"{where}: fetch by id answered {fetched.status_code}",
        )
    unknown = await ctx.client.complete_state(f"never-{uuid4().hex[:8]}")
    check(unknown.status_code == 404, f"an unknown id answered {unknown.status_code}")
    refused = await ctx.client.complete(complete_request("no-such-provider/model"))
    check(refused.status_code == 422, f"an unknown model answered {refused.status_code}")


async def complete_restart(ctx: CaseContext) -> None:
    """A completion cut off by a restart may have been billed, so it is settled, never run
    again: ``completed`` with no text and its usage, the estimate of what it sent where the
    gateway holds no record of it. The settled answer may land just after the restart."""
    if ctx.target.restart is None:
        raise SkipCase("no restart hook supplied by the caller")
    provider = ctx.providers()[0]
    ctx.script(say("never delivered", delay_s=60))
    request = complete_request(ctx.qualified(provider))
    pending = asyncio.ensure_future(ctx.client.complete(request))
    await ctx.wait_for_model_requests(1)
    new_url = await ctx.target.restart()
    if new_url:
        ctx.target.base_url = ctx.client.base_url = new_url
    await asyncio.gather(pending, return_exceptions=True)
    try:
        async with asyncio.timeout(ctx.target.timeout_s):
            while True:
                fetched = await ctx.client.complete_state(request.request_id)
                status = fetched.status_code
                check(status == 200, f"fetch after the restart answered {status}")
                settled = CompleteResponse.model_validate(fetched.json())
                if settled.state != "running":
                    break
                await asyncio.sleep(0.1)
    except TimeoutError:
        raise AssertionError("the cut completion was never settled") from None
    usage = settled.usage
    check(settled.state == "completed" and not settled.text, f"after the restart: {settled}")
    if usage is None:
        raise AssertionError(f"a settled completion has no usage: {settled}")
    estimate = usage.estimated is True and usage.input_tokens > 0 and usage.output_tokens == 0
    record = bool(ctx.target.model.generations) and usage.estimated is not True
    check(estimate or record, f"billed neither by its estimate nor a record: {usage}")
    again = await ctx.client.complete(request)
    check(again.json() == fetched.json(), f"the repeat answered {again.json()}")
    check(len(ctx.model_requests()) == 1, "the model was called again for a cut completion")
