"""Count provider binding writes and lease attempts across real host preparation."""

from __future__ import annotations

import asyncio
from typing import Any

from mux.state.lease import Lease, LeaseBusy
from mux.state.store import StateStore


class WorkerLost(Exception):
    """Stands for a process that ends: nothing after it runs, nothing is cleaned up by name."""


class ObservedStore:
    def __init__(self, base: StateStore) -> None:
        self.base = base
        self.binding_writes = 0
        self.lease_attempts = 0
        self.blocked = asyncio.Event()

    def __getattr__(self, name: str) -> Any:
        return getattr(self.base, name)

    async def put_binding(self, *args: Any, **kwargs: Any) -> Any:
        self.binding_writes += 1
        return await self.base.put_binding(*args, **kwargs)

    async def acquire_lease(self, *args: Any, **kwargs: Any) -> Lease:
        self.lease_attempts += 1
        try:
            return await self.base.acquire_lease(*args, **kwargs)
        except LeaseBusy:
            self.blocked.set()
            raise


class LostBeforeBinding(ObservedStore):
    """The worker is lost once the conversation is made and before its binding is written."""

    async def put_binding(self, *args: Any, **kwargs: Any) -> Any:
        self.binding_writes += 1
        raise WorkerLost
