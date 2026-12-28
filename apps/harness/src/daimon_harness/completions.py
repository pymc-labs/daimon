"""`POST /v0/complete`: one metered model request outside any turn.

The row is written before the model is called, so a restart can tell a request
that may have been billed from one that never ran. The call is streamed, so the
gateway names its generation before the body, and it runs on when the POST that
started it is cut; the caller reads it by id. A call that ended without usage, or
failed after it was sent, is answered `completed` with no text and its usage: the
gateway's record of it, else an estimate (`relay.report`). A row a restart left
`running` is settled the same way. The same id and body returns the stored answer,
a different body is refused. The store needs a directory and a provider registry,
not a supervisor.
"""

from __future__ import annotations

import asyncio
import hashlib
import json
import logging
import sqlite3
import time
from collections.abc import Callable, Mapping
from pathlib import Path
from typing import Literal, cast

import httpx
from mux.drivers.selfhosted.wire import (
    CompleteRequest,
    CompleteResponse,
    UsageData,
    required_capabilities,
)
from pydantic import JsonValue

from .errors import HarnessError
from .journal import connect
from .providers import Provider, ProviderRegistry, UnknownModelError
from .relay import (
    REFUSED,
    Emit,
    EventStream,
    Usage,
    check_extras,
    fields,
    forward,
    input_estimate,
    lookups,
    parse,
    report,
    text,
    usage_record,
)

logger = logging.getLogger("daimon_harness.completions")

RETENTION_S = 7 * 24 * 3600
ANTHROPIC_VERSION = "2023-06-01"
# Messages style has no effort knob of its own: an extended-thinking budget stands in.
THINKING_BUDGET = {"low": 1024, "medium": 4096, "high": 16384}
MIN_THINKING_BUDGET = 1024
FAILED = {"kind": "model_failed", "message": "Model request failed", "retryable": False}
# With a late lookup (under 90 s) this ends well inside the caller's 300 s follow-up.
CALL_TIMEOUT_S = 120.0


class CompleteRefused(Exception):
    """The request is answered with this HTTP status and detail instead of a response."""

    def __init__(self, status: int, detail: str | Mapping[str, object]) -> None:
        super().__init__(str(detail))
        self.status = status
        self.detail = detail


def request_digest(request: CompleteRequest) -> str:
    body = json.dumps(request.model_dump(mode="json"), sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(body.encode()).hexdigest()


def message_text(content: object) -> tuple[str, bool]:
    """The text of a content list (or string) and whether it holds a refusal part."""
    if isinstance(content, str):
        return content, False
    items = cast(list[object], content) if isinstance(content, list) else []
    parts = [fields(part) for part in items]
    answer = "".join(
        text(part.get("text")) or "" for part in parts if part.get("type") != "refusal"
    )
    return answer, any(part.get("type") == "refusal" for part in parts)


def read_answer(style: str, body: Mapping[str, object]) -> tuple[str, bool]:
    """The answer text and whether the model refused, from one non-streaming body."""
    match style:
        case "chat_completions":
            choice = fields(next(iter(cast(list[object], body.get("choices") or [])), None))
            message = fields(choice.get("message"))
            answer, refusal = message_text(message.get("content"))
            return answer, bool(
                refusal or message.get("refusal") or choice.get("finish_reason") == "content_filter"
            )
        case "responses":
            answers: list[str] = []
            refusals = False
            for item in cast(list[object], body.get("output") or []):
                piece, refusal = message_text(fields(item).get("content"))
                answers.append(piece)
                refusals = refusals or refusal
            filtered = fields(body.get("incomplete_details")).get("reason") == "content_filter"
            return "".join(answers), refusals or filtered
        case _:
            answer, _ = message_text(body.get("content"))
            return answer, body.get("stop_reason") == "refusal"


def read_stream(style: str, stream: bytes) -> tuple[str, bool]:
    """The answer text and whether the model refused, from one streamed answer."""
    found = EventStream().feed(stream + b"\n\n")
    events = [event for _, data in found if data and (event := parse(data)) is not None]
    match style:
        case "chat_completions":
            parts: list[str] = []
            refused = False
            for event in events:
                for item in cast(list[object], event.get("choices") or []):
                    choice = fields(item)
                    delta = fields(choice.get("delta"))
                    parts.append(text(delta.get("content")) or "")
                    filtered = choice.get("finish_reason") == "content_filter"
                    refused = refused or bool(delta.get("refusal")) or filtered
            return "".join(parts), refused
        case "responses":
            done = [fields(event.get("response")) for event in events if "response" in event]
            return read_answer(style, done[-1] if done else {})
        case _:
            deltas = [fields(event.get("delta")) for event in events]
            answer = "".join(text(delta.get("text")) or "" for delta in deltas)
            return answer, any(delta.get("stop_reason") == "refusal" for delta in deltas)


def request_body(
    provider: Provider, upstream: str, request: CompleteRequest, quiet: str | None = None
) -> dict[str, object]:
    """The provider's streaming request for `request`, with effort in its API style. A call
    that asks for none sends `quiet` (`catalog.quiet_effort`), and where thinking cannot be
    turned off its least thinking comes on top of `max_tokens`, so an answer still fits."""
    asked = None if request.effort == "none" else request.effort
    quiet = None if asked else quiet
    effort = asked or quiet
    limit = request.max_tokens + (MIN_THINKING_BUDGET if quiet not in (None, "none") else 0)
    body: dict[str, object] = {"model": upstream, "stream": True}
    match provider.api:
        case "chat_completions":
            messages = [{"role": "user", "content": request.prompt}]
            if request.system:
                messages.insert(0, {"role": "system", "content": request.system})
            body |= {"messages": messages, "max_tokens": limit}
            body["stream_options"] = {"include_usage": True}
            if effort:
                body["reasoning_effort"] = effort
        case "responses":
            body |= {"input": request.prompt, "max_output_tokens": limit}
            body["store"] = False
            if request.system:
                body["instructions"] = request.system
            if effort:
                body["reasoning"] = {"effort": effort}
        case "messages":
            body |= {
                "messages": [{"role": "user", "content": request.prompt}],
                "max_tokens": limit,
            }
            if request.system:
                body["system"] = request.system
            if effort and effort != "none":
                budget = (
                    MIN_THINKING_BUDGET if quiet else min(THINKING_BUDGET[effort], limit * 3 // 4)
                )
                if budget < MIN_THINKING_BUDGET:
                    raise CompleteRefused(422, "max_tokens_too_small_for_effort")
                body["thinking"] = {"type": "enabled", "budget_tokens": budget}
    return body


class Completions:
    """The completions table in `root` and the one model call each row stands for."""

    def __init__(
        self,
        root: Path,
        registry: ProviderRegistry,
        client: httpx.AsyncClient,
        auth: Mapping[str, Mapping[str, str]],
        capabilities: frozenset[str],
        clock: Callable[[], float] = time.time,
        quiet_effort: Callable[[str], str | None] = lambda _model: None,
    ) -> None:
        self.registry = registry
        self.quiet_effort = quiet_effort
        self.client = client
        self.auth = auth
        self.capabilities = capabilities
        self.clock = clock
        self.running: set[asyncio.Task[CompleteResponse]] = set()
        root.mkdir(parents=True, exist_ok=True)
        self.db = connect(root / "completions.sqlite3")
        self.db.execute(
            "CREATE TABLE IF NOT EXISTS completions (request_id TEXT PRIMARY KEY, "
            "body_sha256 TEXT NOT NULL, state TEXT NOT NULL, response_json TEXT, "
            "started_at REAL NOT NULL, meter_json TEXT)"
        )
        if "meter_json" not in {
            row[1] for row in self.db.execute("PRAGMA table_info(completions)")
        }:
            self.db.execute("ALTER TABLE completions ADD COLUMN meter_json TEXT")
        self.db.commit()

    def recover(self) -> None:
        """At process start, with the event loop running: a row still running was cut off.
        It is settled by its usage (`settle`); one from before meters were kept reads `lost`."""
        for request_id, meter_json in self.db.execute(
            "SELECT request_id, meter_json FROM completions "
            "WHERE state='running' AND meter_json IS NOT NULL"
        ).fetchall():
            self.settle(request_id, json.loads(meter_json))
        self.db.execute(
            "UPDATE completions SET state='lost' WHERE state='running' AND meter_json IS NULL"
        )
        self.prune()

    def settle(self, request_id: str, meter: Mapping[str, JsonValue]) -> None:
        """Answer a cut-off row with no text and its usage: the gateway's record of its
        generation, else the estimate of what it sent."""
        model, sent, generation = meter.get("model"), meter.get("sent"), meter.get("generation_id")
        estimate = Usage(
            sent if type(sent) is int else 0,
            0,
            0,
            0,
            generation_id=generation if isinstance(generation, str) else None,
            estimated=True,
        )

        async def emit(kind: str, data: dict[str, JsonValue]) -> None:
            if kind == "usage":
                self.finish(request_id, answered(request_id, str(model), data))

        try:
            provider = self.registry.resolve(str(model)).provider
        except UnknownModelError:  # no longer served: the estimate stands
            self.finish(
                request_id,
                answered(request_id, str(model), usage_record(request_id, str(model), estimate)),
            )
            return
        report(provider, self.auth.get(provider.id, {}), emit, request_id, str(model), estimate)

    def prune(self) -> None:
        self.db.execute(
            "DELETE FROM completions WHERE started_at < ?", (self.clock() - RETENTION_S,)
        )
        self.db.commit()

    async def close(self) -> None:
        for task in self.running:  # left `running`: the next start settles it
            task.cancel()
        await asyncio.gather(*self.running, return_exceptions=True)
        await self.client.aclose()
        self.db.close()

    def stored(self, row: sqlite3.Row | tuple[str, str, str | None]) -> CompleteResponse:
        request_id, state, response_json = row
        if response_json is not None:
            return CompleteResponse.model_validate_json(response_json)
        return CompleteResponse(
            request_id=request_id, state=cast(Literal["running", "lost"], state)
        )

    def lookup(self, request_id: str) -> CompleteResponse | None:
        row = self.db.execute(
            "SELECT request_id, state, response_json FROM completions WHERE request_id=?",
            (request_id,),
        ).fetchone()
        return None if row is None else self.stored(row)

    def finish(self, request_id: str, response: CompleteResponse) -> None:
        self.db.execute(
            "UPDATE completions SET state=?, response_json=? WHERE request_id=?",
            (response.state, response.model_dump_json(), request_id),
        )
        self.db.commit()

    async def complete(self, request: CompleteRequest) -> CompleteResponse:
        if required_capabilities(request) - self.capabilities:
            raise CompleteRefused(422, "unsupported_capability")
        digest = request_digest(request)
        row = self.db.execute(
            "SELECT body_sha256 FROM completions WHERE request_id=?", (request.request_id,)
        ).fetchone()
        if row is not None:
            if row[0] != digest:
                raise CompleteRefused(409, "request_id_conflict")
            if (known := self.lookup(request.request_id)) is not None:
                return known
        try:
            resolved = self.registry.resolve(request.model)
        except UnknownModelError:
            raise CompleteRefused(422, "unknown_model") from None
        try:
            check_extras(resolved.provider, False, request.hosts)
        except HarnessError as exc:
            raise CompleteRefused(422, exc.kind) from None
        quiet = self.quiet_effort(resolved.qualified_id)
        answer_body = request_body(resolved.provider, resolved.upstream_id, request, quiet)
        body = json.dumps(answer_body).encode()
        # Written before any model I/O, and not awaited between the check above and here.
        self.prune()
        meter = {"model": request.model, "sent": input_estimate(body)}
        self.db.execute(
            "INSERT INTO completions VALUES (?, ?, 'running', NULL, ?, ?)",
            (request.request_id, digest, self.clock(), json.dumps(meter)),
        )
        self.db.commit()
        # A cut POST leaves the call running: its answer is read by id, never run again.
        task = asyncio.create_task(self.run(request, resolved.provider, body))
        self.running.add(task)
        task.add_done_callback(self.running.discard)
        response = await asyncio.shield(task)
        if response.state == "lost":
            raise CompleteRefused(502, FAILED)
        return response

    async def run(
        self, request: CompleteRequest, provider: Provider, body: bytes
    ) -> CompleteResponse:
        """The row's one model call, to its stored answer."""
        records: list[dict[str, JsonValue]] = []
        unknown: list[dict[str, JsonValue]] = []

        async def emit(kind: str, data: dict[str, JsonValue]) -> None:
            if kind == "usage":
                records.append(data)
            elif data.get("kind") == "usage_unavailable":
                unknown.append(data)

        answer, refused, failed = "", False, False
        try:
            async with asyncio.timeout(CALL_TIMEOUT_S):
                answer, refused = await self.call(request, provider, body, emit)
        except Exception as exc:
            failed = True
            logger.warning(
                "complete.failed request_id=%s kind=%s", request.request_id, type(exc).__name__
            )
        if unknown and (lookup := lookups.get(request.request_id)) is not None:
            await lookup
        never_billed = usage_record(request.request_id, request.model, REFUSED)
        if len(records) != 1 or (failed and records[0] == never_billed):  # unsent or refused
            response = CompleteResponse(request_id=request.request_id, state="lost")
        elif failed:  # sent and paid for: billed with no answer
            response = answered(request.request_id, request.model, records[0])
        else:
            response = answered(request.request_id, request.model, records[0], answer, refused)
        self.finish(request.request_id, response)
        return response

    async def call(
        self, request: CompleteRequest, provider: Provider, body: bytes, emit: Emit
    ) -> tuple[str, bool]:
        headers = {"anthropic-version": ANTHROPIC_VERSION} if provider.api == "messages" else None

        async def named(request_id: str, generation_id: str) -> None:
            """A restart can still find the record of the generation the answer named."""
            self.db.execute(
                "UPDATE completions SET meter_json=json_set(meter_json, '$.generation_id', ?) "
                "WHERE request_id=?",
                (generation_id, request_id),
            )
            self.db.commit()

        async with forward(
            self.client,
            provider,
            self.auth.get(provider.id, {}),
            request.model,
            body,
            emit,
            headers=headers,
            hosts=request.hosts,
            request_id=request.request_id,
            named=named,
        ) as reply:
            answer = b"".join([chunk async for chunk in reply.chunks()])
            if reply.refused or reply.errored:
                raise HarnessError("model_failed", "Model request failed")
            streamed = "text/event-stream" in reply.content_type
        if streamed:
            return read_stream(provider.api, answer)
        return read_answer(provider.api, parse(answer) or {})


def answered(
    request_id: str,
    model: str,
    record: Mapping[str, JsonValue],
    answer: str = "",
    refused: bool = False,
) -> CompleteResponse:
    usage = UsageData.model_validate({**record, "request_id": request_id, "model": model})
    return CompleteResponse(
        request_id=request_id, state="completed", text=answer, refused=refused, usage=usage
    )
