"""The result an agent step's attempt recorded (`step.output_recorded`), and how it settles.

`step_tools` writes it; `runs` and `agent_step` settle a step from it.
"""

from __future__ import annotations

import uuid
from dataclasses import dataclass
from typing import Final, Literal

from daimon.core.stores.workflow_run_events import step_events
from daimon.core.workflows import engine
from pydantic import JsonValue
from sqlalchemy.ext.asyncio import AsyncSession

RECORDED: Final = "step.output_recorded"
Result = Literal["complete", "fail", "finish_early"]


@dataclass(frozen=True)
class Recorded:
    result: Result
    output: JsonValue = None
    route: str | None = None
    summary: str | None = None
    reason: str | None = None
    kind: str | None = None


async def recorded(
    session: AsyncSession, *, run_id: uuid.UUID, key: str, attempt_id: uuid.UUID
) -> Recorded | None:
    """The result an attempt recorded, if any."""
    events = await step_events(session, run_id, step_key=key, types=[RECORDED])
    mine = [e.data for e in events if e.data.get("attempt") == str(attempt_id)]
    if not mine:
        return None
    d = mine[-1]
    return Recorded(
        d["result"],
        d.get("output"),
        d.get("route"),
        d.get("summary"),
        d.get("reason"),
        d.get("kind"),
    )


def outcome(r: Recorded) -> engine.Outcome:
    """How the executor settles a recorded result."""
    if r.result == "fail":
        return engine.Failed("agent", r.reason or "The agent failed the step")
    return engine.Succeeded(r.output, r.route, r.summary, early=r.result == "finish_early")
