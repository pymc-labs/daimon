"""Existing completion consumers see the legacy exception after the operation settles."""

import asyncio

import pytest
from daimon.core.stores.gemini_runtime_state import complete


class OperationFailure(Exception):
    pass


@pytest.mark.asyncio
@pytest.mark.parametrize("outcome", ["success", "failure", "child_cancel"])
async def test_complete_preserves_legacy_result(outcome, monkeypatch):
    running = asyncio.Event()
    release = asyncio.Event()
    caught = {message: asyncio.Event() for message in ("first", "second")}
    finished = False
    failure = OperationFailure("operation failed")
    child_cancel = asyncio.CancelledError("child cancellation")
    original_shield = asyncio.shield

    async def observe_shield(awaitable):
        try:
            return await original_shield(awaitable)
        except asyncio.CancelledError as error:
            if asyncio.current_task() is caller and error.args and error.args[0] in caught:
                caught[error.args[0]].set()
            raise

    async def operation():
        nonlocal finished
        running.set()
        await asyncio.wait_for(release.wait(), 2)
        finished = True
        if outcome == "failure":
            raise failure
        if outcome == "child_cancel":
            raise child_cancel

    async def run():
        try:
            await complete(operation())
        except (OperationFailure, asyncio.CancelledError) as error:
            return error, finished
        pytest.fail("the caller resumed with no exception")

    monkeypatch.setattr(asyncio, "shield", observe_shield)
    caller = asyncio.create_task(run())
    try:
        await asyncio.wait_for(running.wait(), 2)
        if outcome != "child_cancel":
            for message, seen in caught.items():
                assert caller.cancel(message)
                await asyncio.wait_for(seen.wait(), 2)
                assert not caller.done()
    finally:
        release.set()
        error, finished_at_return = await asyncio.wait_for(caller, 2)

    assert finished_at_return
    if outcome == "failure":
        assert error is failure
    else:
        assert type(error) is asyncio.CancelledError
        assert error.args == ()
        assert error is not child_cancel


@pytest.mark.asyncio
async def test_legacy_child_cancel_with_pending_caller_cancel(record_property):
    running = asyncio.Event()
    release = asyncio.Event()

    async def operation():
        running.set()
        await asyncio.wait_for(release.wait(), 2)
        raise asyncio.CancelledError("child cancellation")

    async def request():
        try:
            await complete(operation())
        except asyncio.CancelledError as error:
            return error

    caller = asyncio.create_task(request())
    try:
        await asyncio.wait_for(running.wait(), 2)
        caller.cancel("caller cancellation")
    finally:
        release.set()
        error = await asyncio.wait_for(caller, 2)
    record_property("detail", f"caller received {type(error).__name__}{error.args!r}")
    # Original shield contract measured on the unmodified Gemini helper.
    assert type(error) is asyncio.CancelledError and error.args == ()
