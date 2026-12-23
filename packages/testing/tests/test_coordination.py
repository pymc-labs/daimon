"""A parked operation stays owned by its caller."""

import asyncio

import pytest
from daimon.testing.coordination import wait_parked


async def test_a_boundary_does_not_cancel_its_owner():
    reached = asyncio.Event()
    release = asyncio.Event()

    async def work():
        reached.set()
        await release.wait()

    owner = asyncio.create_task(work())
    try:
        await wait_parked(reached, owner, "accepted")
        assert not owner.done()
    finally:
        release.set()
        await owner


@pytest.mark.parametrize("ending", ["returned", "raised", "cancelled"])
async def test_an_owner_ending_first_is_observed(ending):
    reached = asyncio.Event()

    async def work():
        if ending == "raised":
            raise ValueError("provider failed")

    owner = asyncio.create_task(work())
    if ending == "cancelled":
        owner.cancel()
    await asyncio.gather(owner, return_exceptions=True)
    if ending == "raised":
        with pytest.raises(ValueError, match="provider failed"):
            await wait_parked(reached, owner, "accepted")
    else:
        with pytest.raises(AssertionError, match="accepted"):
            await wait_parked(reached, owner, "accepted")


async def test_completed_work_cannot_masquerade_as_parked():
    reached = asyncio.Event()

    async def work():
        reached.set()

    owner = asyncio.create_task(work())
    await owner
    with pytest.raises(AssertionError, match="owner ended"):
        await wait_parked(reached, owner, "receipt")


async def test_cancelling_the_observer_leaves_work_with_its_owner():
    reached = asyncio.Event()
    release = asyncio.Event()
    observing = asyncio.Event()

    async def work():
        await release.wait()

    async def observe():
        observing.set()
        await wait_parked(reached, owner, "receipt")

    owner = asyncio.create_task(work())
    observer = asyncio.create_task(observe())
    try:
        await observing.wait()
        observer.cancel()
        with pytest.raises(asyncio.CancelledError):
            await observer
        assert not owner.done()
    finally:
        release.set()
        await owner
