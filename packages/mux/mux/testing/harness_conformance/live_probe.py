"""Operator-run check of a harness against one real provider. Tests and CI never run it.

    HARNESS_LIVE_PROBE=<provider id> HARNESS_TOKEN=... \\
        python -m mux.testing.harness_conformance.live_probe --harness-url URL --model NAME

The harness must serve the named provider with its real credentials. The probe sends paid model
requests as ``<provider id>/NAME``: one tool turn, one PDF turn, one effort turn and, when the
harness and the model support it, one web-search turn. It checks the usage each turn reports and
the model's entry in ``/v0/models``, prints the upstream provider that served each request, and
exits 1 on any failure. ``openai`` is refused: that value keeps selecting the harness's own
fixed-model probe.
"""

from __future__ import annotations

import argparse
import asyncio
import base64
import os
import sys
from collections.abc import Awaitable, Callable, Mapping, Sequence
from decimal import Decimal
from uuid import uuid4

from mux.drivers.selfhosted.wire import Event, ModelEntry, ModelsResponse, TurnRequest

from .client import HarnessClient

ENV_VARIABLE = "HARNESS_LIVE_PROBE"
TOKEN_VARIABLE = "HARNESS_TOKEN"
FIXED_PROBE = "openai"


class ProbeRefused(Exception):
    """The probe was not asked for, or was asked for something it must not do."""


def selected_provider(environ: Mapping[str, str]) -> str:
    """The provider to probe: the variable's value, never unset and never the fixed probe's."""
    provider = environ.get(ENV_VARIABLE, "").strip()
    if not provider:
        raise ProbeRefused(f"set {ENV_VARIABLE}=<provider id> to run this paid probe")
    if provider == FIXED_PROBE:
        raise ProbeRefused(f"{ENV_VARIABLE}={FIXED_PROBE} selects the harness's own probe")
    return provider


def minimal_pdf(text: str) -> bytes:
    """A one-page PDF whose uncompressed content stream carries ``text`` (letters and digits)."""
    stream = f"BT /F1 18 Tf 72 720 Td ({text}) Tj ET".encode()
    objects = [
        b"<< /Type /Catalog /Pages 2 0 R >>",
        b"<< /Type /Pages /Kids [3 0 R] /Count 1 >>",
        b"<< /Type /Page /Parent 2 0 R /MediaBox [0 0 612 792] /Contents 4 0 R "
        b"/Resources << /Font << /F1 5 0 R >> >> >>",
        b"<< /Length %d >>\nstream\n%s\nendstream" % (len(stream), stream),
        b"<< /Type /Font /Subtype /Type1 /BaseFont /Helvetica >>",
    ]
    out, offsets = bytearray(b"%PDF-1.4\n"), list[int]()
    for number, body in enumerate(objects, start=1):
        offsets.append(len(out))
        out += b"%d 0 obj\n%s\nendobj\n" % (number, body)
    table = len(out)
    out += b"xref\n0 %d\n0000000000 65535 f \n" % (len(objects) + 1)
    out += b"".join(b"%010d 00000 n \n" % offset for offset in offsets)
    out += b"trailer\n<< /Size %d /Root 1 0 R >>\nstartxref\n%d\n%%%%EOF\n" % (
        len(objects) + 1,
        table,
    )
    return bytes(out)


def usage_problems(usage: Mapping[str, object], model: str, entry: ModelEntry | None) -> list[str]:
    """What is wrong with one usage event of a real request; empty when it is as expected."""
    problems: list[str] = []
    if usage.get("model") != model:
        problems.append(f"usage names {usage.get('model')!r}, not {model!r}")
    for name in ("input_tokens", "output_tokens"):
        value = usage.get(name)
        if not isinstance(value, int) or value <= 0:
            problems.append(f"{name} is {value!r}")
    if entry is not None and entry.price is not None and entry.price.source == "reported":
        for name in ("cost_usd", "generation_id"):
            if not usage.get(name):
                problems.append(f"the provider reports a cost, but {name} is {usage.get(name)!r}")
    return problems


def cost_floor_problem(usages: Sequence[Mapping[str, object]], entry: ModelEntry | None) -> str:
    """The cost of a turn must at least cover its searches at the listed price."""
    price = entry.price.web_search if entry and entry.price else None
    searches = sum(int(str(u.get("web_searches") or 0)) for u in usages)
    costs = [u.get("cost_usd") for u in usages]
    if price is None or not searches or any(cost is None for cost in costs):
        return ""
    total, floor = sum(Decimal(str(cost)) for cost in costs), searches * Decimal(price)
    return f"cost {total} is below {searches} searches at {price} each" if total < floor else ""


def request_for(
    provider: str,
    model: str,
    text: str,
    *,
    session: str,
    parts: Sequence[Mapping[str, object]] = (),
    **options: object,
) -> TurnRequest:
    tag = uuid4().hex[:12]
    return TurnRequest.model_validate(
        {
            "session_id": session,
            "turn_id": f"probe-turn-{tag}",
            "idempotency_key": f"probe-key-{tag}",
            "model": f"{provider}/{model}",
            "instructions": "You are a harness probe. Answer in one short sentence.",
            "input": [{"type": "text", "text": text}, *parts],
            "mcp_servers": [],
            "skills": [],
            "limits": {"max_tool_calls": 6, "deadline_s": 240},
            **options,
        }
    )


class Probe:
    def __init__(self, client: HarnessClient, provider: str, model: str) -> None:
        self.client, self.provider, self.model = client, provider, model
        self.qualified = f"{provider}/{model}"
        self.session = f"probe-{uuid4().hex[:10]}"
        self.failures: list[str] = []
        self.entry: ModelEntry | None = None

    def report(self, name: str, problems: Sequence[str]) -> None:
        print(
            f"{'FAIL' if problems else 'PASS'}  {name}" + "".join(f"\n      {p}" for p in problems)
        )
        self.failures += [f"{name}: {p}" for p in problems]

    async def turn(
        self, text: str, parts: Sequence[Mapping[str, object]] = (), **options: object
    ) -> list[Event]:
        request = request_for(
            self.provider, self.model, text, session=self.session, parts=parts, **options
        )
        response = await self.client.submit(request)
        if response.status_code != 202:
            raise AssertionError(f"submit answered {response.status_code}: {response.text}")
        return await self.client.wait_ended(self.session, request.turn_id)

    def usages(self, events: Sequence[Event]) -> list[Mapping[str, object]]:
        found: list[Mapping[str, object]] = [e.data for e in events if e.type == "usage"]
        for usage in found:
            print(f"      upstream provider: {usage.get('upstream_provider')!r}")
        return found

    def problems(self, events: Sequence[Event]) -> list[str]:
        ended = events[-1].data
        problems = [f"ended {ended}"] if ended["outcome"] != "completed" else []
        usages = self.usages(events)
        if not usages:
            problems.append("no usage event")
        for usage in usages:
            problems += usage_problems(usage, self.qualified, self.entry)
        return problems

    async def run(self) -> None:
        health = await self.client.health()
        listed = set(health.capabilities)
        if "providers" not in listed:
            self.report("providers", ["the harness does not list providers"])
            return
        await self.guarded("models", self.check_models)
        await self.guarded("tool turn", self.check_tool_turn)
        if "file_parts" in listed:
            await self.guarded("pdf turn", self.check_pdf_turn)
        if "effort" in listed:
            await self.guarded("effort turn", self.check_effort_turn)
        if "web_search" in listed and self.entry and "web_search" in self.entry.supports:
            await self.guarded("web search turn", self.check_search_turn)

    async def guarded(self, name: str, check: Callable[[], Awaitable[None]]) -> None:
        try:
            await check()
        except Exception as error:
            self.report(name, [f"{type(error).__name__}: {error}"])

    async def check_models(self) -> None:
        response = await self.client.models()
        problems: list[str] = []
        if response.status_code != 200:
            problems.append(f"GET /v0/models answered {response.status_code}")
        else:
            listing = ModelsResponse.model_validate(response.json())
            self.entry = next((m for m in listing.models if m.id == self.qualified), None)
            if self.entry is None:
                problems.append(f"{self.qualified} is not listed")
            elif self.entry.price is None:
                problems.append(f"{self.qualified} has no price")
            else:
                print(f"      price source: {self.entry.price.source}")
        self.report("models", problems)

    async def check_tool_turn(self) -> None:
        marker = f"PROBE-{uuid4().hex[:10]}"
        events = await self.turn(f"Run the shell command `echo {marker}` and tell me its output.")
        problems = self.problems(events)
        results = [e for e in events if e.type == "tool_result"]
        if not any(marker in str(e.data["output"]) for e in results):
            problems.append("no tool result carries the command's output")
        self.report("tool turn", problems)

    async def check_pdf_turn(self) -> None:
        word = f"PDFWORD{uuid4().hex[:8].upper()}"
        part = {
            "type": "file",
            "media_type": "application/pdf",
            "filename": "probe.pdf",
            "data_b64": base64.b64encode(minimal_pdf(word)).decode(),
        }
        events = await self.turn("Read the attached PDF and say the word on it.", parts=[part])
        problems = self.problems(events)
        said = " ".join(str(e.data["parts"]) for e in events if e.type == "agent_message")
        if word not in said:
            problems.append("the answer does not contain the word in the PDF")
        self.report("pdf turn", problems)

    async def check_effort_turn(self) -> None:
        events = await self.turn("What is 17 times 23?", effort="low")
        self.report("effort turn", self.problems(events))

    async def check_search_turn(self) -> None:
        events = await self.turn(
            "Search the web for the current stable release of Python and name it.",
            web_search=True,
        )
        usages = self.usages(events)
        problems = self.problems(events)
        if not sum(int(str(u.get("web_searches") or 0)) for u in usages):
            problems.append("no web search was counted")
        if floor := cost_floor_problem(usages, self.entry):
            problems.append(floor)
        self.report("web search turn", problems)


async def run_probe(harness_url: str, token: str, provider: str, model: str) -> int:
    client = HarnessClient(harness_url.rstrip("/"), token, timeout_s=300)
    probe = Probe(client, provider, model)
    try:
        await probe.run()
    finally:
        await client.aclose()
    print(f"{len(probe.failures)} problems")
    return 1 if probe.failures else 0


def main(argv: Sequence[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0] if __doc__ else None)
    parser.add_argument("--harness-url", required=True)
    parser.add_argument("--model", required=True, help="the model's name at the provider")
    args = parser.parse_args(argv)
    try:
        provider = selected_provider(os.environ)
    except ProbeRefused as refused:
        sys.exit(str(refused))
    token = os.environ.get(TOKEN_VARIABLE, "")
    if not token:
        sys.exit(f"set {TOKEN_VARIABLE} to the harness's bearer token")
    sys.exit(asyncio.run(run_probe(args.harness_url, token, provider, args.model)))


if __name__ == "__main__":
    main()
