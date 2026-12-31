"""The Interactions and Environments API at the HTTP edge, under the real SDK."""

from __future__ import annotations

import asyncio
from collections import deque

import httpx

from mux.drivers.gemini.transport import Object


class Edge:
    """Replies at the HTTP edge, with request bytes kept independently.

    Observed (`probes/manual/gemini_background_agent.py`): both creates answer 200 with
    an `id`, and a cancel answers 200, after which the run reads `cancelled`.
    Synthetic: every id, an error status and its body (`responses` takes a status, an
    object, or the raw bytes of a 200), and whatever a test puts in `responses`, `reads`
    and `environment` (a self-hosted environment's `environment_key` has no probe).
    """

    def __init__(self) -> None:
        self.posts: list[bytes] = []
        self.environments: list[bytes] = []
        self.uploads: list[bytes] = []
        self.cancels: list[str] = []
        self.environment: Object = {"id": "e1"}
        self.responses: deque[Object | int | bytes] = deque()
        self.reads: dict[str, Object] = {}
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
            return httpx.Response(200, json=self.environment)
        if request.method == "PUT" and "/files/" in path:
            self.uploads.append(request.content)
            return httpx.Response(200, json={})
        if request.method == "POST" and path.endswith("/interactions"):
            if self.fail_connection:
                raise httpx.ConnectError("connection refused", request=request)
            self.posts.append(request.content)
            reply = self.responses.popleft()
            if isinstance(reply, int):
                return httpx.Response(
                    reply, json={"error": {"code": reply, "message": "Unavailable"}}
                )
            if isinstance(reply, bytes):
                return httpx.Response(200, content=reply)
            self.reads[str(reply.get("id"))] = reply
            return httpx.Response(200, json=reply)
        if request.method == "POST" and path.endswith("/cancel"):
            id_ = path.split("/")[-2]
            self.cancels.append(id_)
            self.reads[id_] = {**self.reads[id_], "status": "cancelled"}
            return httpx.Response(200, json=self.reads[id_])
        if request.method == "GET" and "/interactions/" in path:
            saved = self.reads.get(path.rsplit("/", 1)[-1])
            return httpx.Response(200, json=saved) if saved is not None else httpx.Response(404)
        raise AssertionError("Unexpected provider operation")
