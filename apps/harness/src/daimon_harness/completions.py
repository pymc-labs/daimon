"""`POST /v0/complete`: one metered model request outside any turn.

The row is written before the model is called, so a restart can tell a request
that may have been billed from one that never ran: a row still `running` after a
restart reads `lost`. The same id and body returns the stored answer, a different
body is refused, and the answer carries the request's single usage record. The
store needs a directory and a provider registry, not a supervisor.
"""

from __future__ import annotations

import hashlib
import json
import logging
import sqlite3
import time
from collections.abc import Callable, Mapping
from dataclasses import replace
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
from .relay import Emit, check_extras, fields, forward, parse, text

logger = logging.getLogger("daimon_harness.completions")

RETENTION_S = 7 * 24 * 3600
ANTHROPIC_VERSION = "2023-06-01"
# Messages style has no effort knob of its own: an extended-thinking budget stands in.
THINKING_BUDGET = {"low": 1024, "medium": 4096, "high": 16384}
MIN_THINKING_BUDGET = 1024
FAILED = {"kind": "model_failed", "message": "Model request failed", "retryable": False}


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


def request_body(provider: Provider, upstream: str, request: CompleteRequest) -> dict[str, object]:
    """The provider's non-streaming request for `request`, with effort in its API style."""
    effort = None if request.effort == "none" else request.effort
    body: dict[str, object] = {"model": upstream, "stream": False}
    match provider.api:
        case "chat_completions":
            messages = [{"role": "user", "content": request.prompt}]
            if request.system:
                messages.insert(0, {"role": "system", "content": request.system})
            body |= {"messages": messages, "max_tokens": request.max_tokens}
            if effort:
                body["reasoning_effort"] = effort
        case "responses":
            body |= {"input": request.prompt, "max_output_tokens": request.max_tokens}
            body["store"] = False
            if request.system:
                body["instructions"] = request.system
            if effort:
                body["reasoning"] = {"effort": effort}
        case "messages":
            body |= {
                "messages": [{"role": "user", "content": request.prompt}],
                "max_tokens": request.max_tokens,
            }
            if request.system:
                body["system"] = request.system
            if effort:
                budget = min(THINKING_BUDGET[effort], request.max_tokens * 3 // 4)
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
    ) -> None:
        self.registry = registry
        self.client = client
        self.auth = auth
        self.capabilities = capabilities
        self.clock = clock
        root.mkdir(parents=True, exist_ok=True)
        self.db = connect(root / "completions.sqlite3")
        self.db.execute(
            "CREATE TABLE IF NOT EXISTS completions (request_id TEXT PRIMARY KEY, "
            "body_sha256 TEXT NOT NULL, state TEXT NOT NULL, response_json TEXT, "
            "started_at REAL NOT NULL)"
        )
        self.db.commit()

    def recover(self) -> None:
        """At process start: rows still running were cut off, so they read `lost`."""
        self.db.execute("UPDATE completions SET state='lost' WHERE state='running'")
        self.prune()

    def prune(self) -> None:
        self.db.execute(
            "DELETE FROM completions WHERE started_at < ?", (self.clock() - RETENTION_S,)
        )
        self.db.commit()

    async def close(self) -> None:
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
            check_extras(resolved.provider, request.routing, False)
        except UnknownModelError:
            raise CompleteRefused(422, "unknown_model") from None
        except HarnessError:
            raise CompleteRefused(422, "unsupported_field") from None
        body = json.dumps(request_body(resolved.provider, resolved.upstream_id, request)).encode()
        # Written before any model I/O, and not awaited between the check above and here.
        self.prune()
        self.db.execute(
            "INSERT INTO completions VALUES (?, ?, 'running', NULL, ?)",
            (request.request_id, digest, self.clock()),
        )
        self.db.commit()
        response = CompleteResponse(request_id=request.request_id, state="lost")
        try:
            response = await self.call(request, resolved.provider, body)
        except HarnessError:
            raise CompleteRefused(502, FAILED) from None
        except Exception as exc:
            logger.warning(
                "complete.failed request_id=%s kind=%s", request.request_id, type(exc).__name__
            )
            raise CompleteRefused(502, FAILED) from None
        finally:  # a cancelled or failed call is lost: never run again under this id
            self.finish(request.request_id, response)
        return response

    async def call(
        self, request: CompleteRequest, provider: Provider, body: bytes
    ) -> CompleteResponse:
        records: list[dict[str, JsonValue]] = []

        async def emit(kind: str, data: dict[str, JsonValue]) -> None:
            if kind == "usage":
                records.append(data)

        emitter: Emit = emit
        headers = {"anthropic-version": ANTHROPIC_VERSION} if provider.api == "messages" else None
        async with forward(
            self.client,
            replace(provider, usage_lookup=None),  # only the usage reported while it runs counts
            self.auth.get(provider.id, {}),
            request.model,
            body,
            emitter,
            headers=headers,
            routing=request.routing,
        ) as reply:
            answer = b"".join([chunk async for chunk in reply.chunks()])
            if reply.refused:
                raise HarnessError("model_failed", "Model request failed")
        if len(records) != 1:  # the provider reported no usage
            return CompleteResponse(request_id=request.request_id, state="lost")
        text_out, refused = read_answer(provider.api, parse(answer) or {})
        usage = UsageData.model_validate(
            {**records[0], "request_id": request.request_id, "model": request.model}
        )
        return CompleteResponse(
            request_id=request.request_id,
            state="completed",
            text=text_out,
            refused=refused,
            usage=usage,
        )
