"""Run apps/harness on loopback with its real OpenAI Agents SDK loop, in its own process.

Launched by ``test_harness_conformance.py`` so the restart case can SIGKILL a real process
and start another on the same home. Prints ``PORT=<n>`` once it is listening.

The child also lets the deadline case expire the supervisor's timer once a model call is in flight.
"""

from __future__ import annotations

import argparse
import asyncio
import os
import socket
from pathlib import Path
from typing import Annotated

import uvicorn
from daimon_harness.codex_adapter import CodexModelAdapter
from daimon_harness.model_adapter import AzureModelAdapter, ModelAdapter
from daimon_harness.pi_adapter import PiModelAdapter
from daimon_harness.providers import load_registry
from daimon_harness.relay import provider_auth
from daimon_harness.runtime import TurnContext
from daimon_harness.service import Supervisor, create_app, served_registry
from fastapi import FastAPI, Header, HTTPException, Response
from mux.drivers.selfhosted.wire import TurnRequest
from pydantic import JsonValue


def real_loop_adapter(
    fake_model_url: str, loop: str = "agents_sdk", codex_binary: str = ""
) -> ModelAdapter:
    """A real harness model loop, aimed at the fake model.

    ``agents_sdk`` is ``AzureModelAdapter``; ``codex`` is ``CodexModelAdapter`` (a subclass that
    reuses the same endpoint and key capture, sending Responses requests to
    ``<endpoint>/openai/responses`` through its loopback relay).

    Why this shape: test mode refuses an ``AzureModelAdapter`` instance and any
    ``AZURE_OPENAI_API_KEY`` in the environment, and the production adapter reads its endpoint
    from the environment. So the instance is built while two placeholder variables point at the
    fake server, the variables are removed again, and a plain wrapper object (not an
    ``AzureModelAdapter``) delegates ``run`` to it. This is the same trick apps/harness's own
    interop tests use. If the adapter's constructor, its environment variable names or the
    ``run`` signature change (see the ``model_adapter`` reshape in progress), only this
    function needs updating.
    """
    os.environ["AZURE_OPENAI_ENDPOINT"] = fake_model_url
    os.environ["AZURE_OPENAI_API_KEY"] = "offline-placeholder"
    if codex_binary:
        os.environ["HARNESS_CODEX_BINARY"] = codex_binary
    try:
        sdk = CodexModelAdapter() if loop == "codex" else AzureModelAdapter()
    finally:
        for name in ("AZURE_OPENAI_ENDPOINT", "AZURE_OPENAI_API_KEY", "HARNESS_CODEX_BINARY"):
            os.environ.pop(name, None)

    class RealLoop:
        async def run(self, context: TurnContext, history: list[JsonValue]) -> list[JsonValue]:
            return await sdk.run(context, history)

    return RealLoop()


def pi_loop_adapter(home: Path) -> ModelAdapter:
    """The pi loop as the service builds it, from the providers file and keys in the environment,
    but with no UID switch (test mode never has one) and the pinned binary.

    The instance itself is passed on, not a wrapper: the service gives the pi adapter its model
    catalog and picks its placeholder by type.
    """
    served = served_registry("pi", load_registry(os.environ))
    binary = os.environ["HARNESS_PI_BINARY"]
    return PiModelAdapter(served, provider_auth(served, os.environ), binary, home / "pi", None)


def control_turn_deadlines(app: FastAPI, token: str) -> None:
    """Check and expire the actual asyncio timeout in this child process."""
    timers: dict[str, tuple[asyncio.Timeout, str | None]] = {}
    supervisor: Supervisor = app.state.supervisor
    turn_timeout = supervisor.turn_timeout

    def record_timeout(request: TurnRequest) -> asyncio.Timeout:
        clock = asyncio.get_running_loop().time
        before = clock()
        timer = turn_timeout(request)
        after = clock()
        when = timer.when()
        duration = request.limits.deadline_s
        # Bracket the timer's clock read in case the process is interrupted during setup.
        tolerance = 0.01
        schedule_error = None
        if when is None:
            schedule_error = f"expected a {duration:g}s deadline, but none was scheduled"
        elif not before + duration - tolerance <= when <= after + duration + tolerance:
            schedule_error = f"expected a {duration:g}s deadline, scheduled {when - before:g}s"
        timers[request.turn_id] = (timer, schedule_error)
        # A completion or cancellation must release the timer even if no test expires it.
        supervisor.tasks[request.turn_id].add_done_callback(
            lambda _: timers.pop(request.turn_id, None)
        )
        return timer

    app.state.supervisor.turn_timeout = record_timeout

    async def expire(turn_id: str, authorization: Annotated[str, Header()]) -> Response:
        if authorization != f"Bearer {token}":
            raise HTTPException(401)
        recorded = timers.get(turn_id)
        if recorded is None:
            raise HTTPException(409, "turn has no active deadline")
        timer, schedule_error = recorded
        if schedule_error is not None:
            raise HTTPException(409, schedule_error)
        if timer.expired():
            raise HTTPException(409, "turn has no active deadline")
        try:
            timer.reschedule(asyncio.get_running_loop().time())
        except RuntimeError:  # the turn left the timer while its history is still being saved
            raise HTTPException(409, "turn has no active deadline") from None
        return Response(status_code=204)

    app.add_api_route("/test/expire-deadline/{turn_id}", expire, methods=["POST"], status_code=204)


async def serve(home: Path, fake_model_url: str, token: str, loop: str, codex_binary: str) -> None:
    adapter = (
        pi_loop_adapter(home)
        if loop == "pi"
        else real_loop_adapter(fake_model_url, loop, codex_binary)
    )
    app = create_app(home=home, token=token, adapter=adapter)
    control_turn_deadlines(app, token)
    listener = socket.socket()
    listener.bind(("127.0.0.1", 0))
    server = uvicorn.Server(uvicorn.Config(app, log_level="error", lifespan="on"))
    task = asyncio.create_task(server.serve(sockets=[listener]))
    while not server.started:
        if task.done():
            await task
        await asyncio.sleep(0.01)
    print(f"PORT={listener.getsockname()[1]}", flush=True)
    await task


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--home", type=Path, required=True)
    parser.add_argument("--fake-model-url", required=True)
    parser.add_argument("--token", required=True)
    parser.add_argument("--loop", choices=["agents_sdk", "codex", "pi"], default="agents_sdk")
    parser.add_argument("--codex-binary", default="")
    args = parser.parse_args()
    asyncio.run(serve(args.home, args.fake_model_url, args.token, args.loop, args.codex_binary))


if __name__ == "__main__":
    main()
