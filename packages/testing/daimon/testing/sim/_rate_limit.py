"""Rolling one-minute request budgets for simulated provider routes."""

from __future__ import annotations

import re
from collections import deque
from collections.abc import Awaitable, Callable
from math import ceil

import httpx
from daimon.testing.sim.network import Handler

_WINDOW_SECONDS = 60


class RollingWindow:
    def __init__(self, budget: int, clock: Callable[[], float]) -> None:
        self._budget = budget
        self._clock = clock
        self._admitted: deque[float] = deque()

    def wrap(self, handler: Handler, *, body: dict[str, object] | None = None) -> Handler:
        def answer(
            request: httpx.Request, match: re.Match[str]
        ) -> httpx.Response | Awaitable[httpx.Response]:
            now = self._clock()
            while self._admitted and now - self._admitted[0] >= _WINDOW_SECONDS:
                self._admitted.popleft()
            if len(self._admitted) == self._budget:
                retry_after = ceil(_WINDOW_SECONDS - (now - self._admitted[0]))
                return httpx.Response(429, headers={"Retry-After": str(retry_after)}, json=body)
            self._admitted.append(now)
            return handler(request, match)

        return answer
