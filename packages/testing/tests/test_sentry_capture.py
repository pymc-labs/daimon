from __future__ import annotations

import asyncio
from contextlib import nullcontext

import pytest
import sentry_sdk
from daimon.testing.sentry_capture import capture_sentry
from sentry_sdk.integrations.asyncio import AsyncioIntegration


@pytest.mark.parametrize("raise_on_exit", [False, True], ids=["normal", "exceptional"])
def test_capture_sentry_restores_previous_client(raise_on_exit: bool) -> None:
    exit_context = (
        pytest.raises(RuntimeError, match="^exit inner capture$")
        if raise_on_exit
        else nullcontext()
    )

    with capture_sentry() as outer_transport:
        outer_client = sentry_sdk.get_client()
        with exit_context, capture_sentry() as inner_transport:
            inner_client = sentry_sdk.get_client()
            assert isinstance(inner_client, sentry_sdk.Client), (
                "inner capture should select a client"
            )
            assert inner_client.transport is inner_transport, (
                "inner capture should use its own transport"
            )
            if raise_on_exit:
                raise RuntimeError("exit inner capture")

        assert inner_client.transport is None, "inner capture should close its client"
        sentry_sdk.capture_message("outer message")

        assert not inner_transport.payloads, "inner transport should receive nothing after exit"
        assert len(outer_transport.payloads) == 1, (
            "outer transport should receive the message after inner exit"
        )
        event = outer_transport.payloads[0]
        assert isinstance(event, dict) and event.get("message") == "outer message", (
            "outer transport should contain the message sent after inner exit"
        )
        assert sentry_sdk.get_client() is outer_client, "outer client should be selected again"


async def test_capture_sentry_stops_wrapping_the_loops_tasks() -> None:
    loop = asyncio.get_running_loop()
    before = loop.get_task_factory()

    # A second capture on this same loop needs its own wrapper, even after an error.
    for raise_on_exit in (True, False):
        exit_context = (
            pytest.raises(RuntimeError, match="^exit capture$") if raise_on_exit else nullcontext()
        )
        with exit_context, capture_sentry(integrations=[AsyncioIntegration()]):
            assert loop.get_task_factory() is not before, "the integration should wrap tasks"
            if raise_on_exit:
                raise RuntimeError("exit capture")
        assert loop.get_task_factory() is before
