"""The Interactions and Environments API at the HTTP edge, under the real SDK."""

from __future__ import annotations

import asyncio
import json
from collections import deque

import httpx

from mux.drivers.gemini.transport import Object


def body(reply: Object | bytes) -> httpx.Response:
    return (
        httpx.Response(200, content=reply)
        if isinstance(reply, bytes)
        else httpx.Response(200, json=reply)
    )


def setup_failed() -> httpx.Response:
    """A create's reply when Gemini could not set its run up.

    Observed (`probes/manual/gemini_create_server_refused.py`): the status and the code, in all
    59 creates whose tool server refused or held its listing 15 s or longer, and in the 30 whose
    body was read, these names and no others. None began a run, and the same create sent again
    began one. Synthetic: the message.
    """
    return httpx.Response(500, json={"error": {"code": "api_error", "message": "no"}})


#: When `environment_read` says an environment was last used, before and after a run in it.
UNUSED, USED = "2026-12-29T02:27:00.68882+00:00", "2026-12-29T02:27:01.68882+00:00"


def environment_read(id_: str, last_accessed: str = UNUSED) -> Object:
    """An environment's read, as far as Daimon uses it.

    Observed (the same probe): `id`, and a `last_accessed` time that every run in the
    environment moves and that a read, or a create that failed to set up, does not (177 of 177).
    Synthetic: the values.
    """
    return {"id": id_, "last_accessed": last_accessed}


def agent_config(model: str) -> Object:
    """What a managed run's create reply and its later read say it runs on.

    Observed (probe: a run states its model, 31 Dec): the model exactly as the request named
    it, and the token limit as a string. No reply had a top-level `model`.
    """
    return {"model": model, "max_total_tokens": "20000", "type": "antigravity"}


def run_reply(
    id_: str = "i1", status: str = "cancelled", model: str = "gemini-3.8-flash"
) -> Object:
    """A cancel's reply: the whole run object, under the id that was asked for.

    Observed (probe: cancel and stream shapes, 31 Dec): these keys, a string `id`, and the
    status. A run cancelled while it generates, or again once it ended, says `cancelled`. One
    cancelled while it waits for a tool result says `requires_action`. `steps` and `usage`
    come only when the run has any: two samples of a repeated cancel differed in `steps`.
    `agent_config` is observed on a create reply and a completed run's read.
    Documented: `object`. Synthetic: every other value.
    """
    return {
        "agent": "antigravity-preview-09-2026",
        "agent_config": agent_config(model),
        "created": "2026-12-31T00:00:00Z",
        "environment": "e1",
        "environment_id": "e1",
        "id": id_,
        "object": "interaction",
        "status": status,
        "tools": [],
        "updated": "2026-12-31T00:00:00Z",
    }


def stream_events(id_: str = "i1", status: str = "completed") -> list[Object]:
    """The events of a run that ended; `Edge` adds the last one, `done`.

    Observed (probe: cancel and stream shapes, 31 Dec), live and replayed: the kinds, their
    order, where each names its run, the keys and the statuses. A step names no run. A
    cancelled run had no step events here, and no `usage`. Synthetic: every id and content.
    """
    run: Object = {
        "agent": "antigravity-preview-09-2026",
        "environment_id": "e1",
        "id": id_,
        "object": "interaction",
        "status": "in_progress",
    }
    steps: list[Object] = [
        {"event_type": "step.start", "index": 0, "step": {"type": "model_output"}},
        {"event_type": "step.delta", "index": 0, "delta": {"type": "text", "text": "done"}},
        {"event_type": "step.stop", "index": 0},
    ]
    ended: Object = {**run, "status": status}
    if status == "completed":
        ended["usage"] = {"total_input_tokens": 10, "total_output_tokens": 20}
    return [
        {"event_type": "interaction.created", "interaction": run},
        {
            "event_type": "interaction.status_update",
            "interaction_id": id_,
            "status": "in_progress",
        },
        *(steps if status == "completed" else []),
        {"event_type": "interaction.completed", "interaction": ended},
    ]


def frame(event: Object | bytes) -> bytes:
    if isinstance(event, bytes):
        return b"data: " + event + b"\n\n"
    return f"event: {event['event_type']}\ndata: {json.dumps(event)}\n\n".encode()


class Edge:
    """Replies at the HTTP edge, with request bytes kept independently.

    Observed (`probes/manual/gemini_background_agent.py`): both creates answer 200 with
    an `id`, and a cancel answers 200, after which the run reads `cancelled`.
    Observed (probe: cancel and stream shapes, 31 Dec): `run_reply`, `stream_events`, an
    `event` line that repeats the kind, and a last event `done` whose data has no fields.
    Documented: that data is `[DONE]`, where the pinned SDK stops reading.
    Synthetic: every id, an error status and its body, and whatever a test puts in
    `responses`, `reads`, `cancel_replies`, `streams` and `environment` (a self-hosted
    environment's `environment_key` has no probe). Bytes stand for a 200's raw body, or
    for one stream event's raw data. A waiting run still reads `requires_action`
    after its cancel (observed 31 Dec, 30 s later), until a test changes `reads`.
    """

    def __init__(self) -> None:
        self.posts: list[bytes] = []
        self.environments: list[bytes] = []
        self.uploads: list[bytes] = []
        self.cancels: list[str] = []
        self.gets: list[str] = []
        self.environment: Object | bytes = {"id": "e1"}
        self.responses: deque[Object | int | bytes | httpx.Response] = deque()
        self.last_accessed = UNUSED
        self.reads: dict[str, Object | bytes] = {}
        self.cancel_replies: dict[str, Object | bytes] = {}
        self.streams: dict[str, list[Object | bytes]] = {}
        self.fail_connection = False
        self.answered = asyncio.Event()
        self.deliver_response: asyncio.Event | None = None

    async def handle(self, request: httpx.Request) -> httpx.Response:
        response = self.reply(request)
        if self.deliver_response is not None and request.method == "POST":
            self.answered.set()
            await self.deliver_response.wait()
        return response

    def reply(self, request: httpx.Request) -> httpx.Response:
        path = request.url.path
        if request.method == "POST" and path.endswith("/environments"):
            self.environments.append(request.content)
            return body(self.environment)
        if request.method == "PUT" and "/files/" in path:
            self.uploads.append(request.content)
            return httpx.Response(200, json={})
        if request.method == "POST" and path.endswith("/interactions"):
            if self.fail_connection:
                raise httpx.ConnectError("connection refused", request=request)
            self.posts.append(request.content)
            reply = self.responses.popleft()
            if isinstance(reply, httpx.Response):
                return reply
            if isinstance(reply, int):
                return httpx.Response(
                    reply, json={"error": {"code": reply, "message": "Unavailable"}}
                )
            if not isinstance(reply, bytes):
                self.reads[str(reply.get("id"))] = reply
            return body(reply)
        if request.method == "POST" and path.endswith("/cancel"):
            id_ = path.split("/")[-2]
            self.cancels.append(id_)
            if id_ in self.cancel_replies:
                return body(self.cancel_replies[id_])
            saved = self.reads[id_]
            assert not isinstance(saved, bytes), "script this cancel's own reply"
            if saved.get("status") != "requires_action":
                saved = self.reads[id_] = {**saved, "status": "cancelled"}
            return body({**run_reply(id_), **saved})
        if request.method == "GET" and "/environments/" in path and "/files" not in path:
            return body(environment_read(path.rsplit("/", 1)[-1], self.last_accessed))
        if request.method == "GET" and "/interactions/" in path:
            id_ = path.rsplit("/", 1)[-1]
            if request.url.params.get("stream") == "true":
                return httpx.Response(
                    200,
                    headers={"content-type": "text/event-stream"},
                    content=b"".join(map(frame, self.streams[id_]))
                    + b"event: done\ndata: [DONE]\n\n",
                )
            self.gets.append(id_)
            saved = self.reads.get(id_)
            return httpx.Response(404) if saved is None else body(saved)
        raise AssertionError("Unexpected provider operation")
