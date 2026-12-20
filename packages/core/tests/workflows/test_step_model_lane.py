"""C3: publish takes a step's own model on an OpenAI lane exactly where the run does, the
lane read through real admission (the channel's revision, else the agent's own)."""

from __future__ import annotations

import uuid
from datetime import UTC, datetime
from types import SimpleNamespace
from typing import Any, cast

import pytest
from daimon.core.config import Settings
from daimon.core.provider_keys import DEFAULT_KEY_ENV
from daimon.core.turn.errors import AdmissionDenied
from daimon.core.workflows import preflight
from daimon.core.workflows.spec import parse_spec

from ..turn.test_backend_selection import initial_backend as initial_backend
from ..turn.test_backend_selection import (
    preference_for,  # pyright: ignore[reportUnknownVariableType]
)
from ..turn.test_backend_selection import selector_host as selector_host
from ..turn.test_provider_dispatch import TENANT


def _place(spec: Any, home: str = "channel") -> Any:
    workflow = SimpleNamespace(
        id=uuid.uuid4(), tenant_id=TENANT, name="T", home_channel_id=home, made_in=None,
        converted_from=None, updated_at=datetime.now(UTC),
    )  # fmt: skip
    return SimpleNamespace(tenant_id=TENANT, spec=spec, workflow=workflow, mode="test")


@pytest.mark.parametrize(
    ("initial_backend", "own"), [("openai", False), (None, True)], indirect=["initial_backend"]
)
async def test_publish_takes_a_step_model_where_its_lane_would(
    selector_host: Any, own: bool, monkeypatch: pytest.MonkeyPatch
) -> None:
    for key in DEFAULT_KEY_ENV.values():
        monkeypatch.setenv(key, "set")
    if own:
        service, agent, actor = preference_for(selector_host)
        await service.set_backend(agent, "openai", 0, actor)
    lane = (await selector_host.admit(None)).backend_revision
    assert lane is not None and lane.backend == "openai", lane
    for model, offered in ((lane.model, True), ("gpt-6.3-astra", True), ("gpt-0-unoffered", False)):
        nodes: dict[str, Any] = {
            "a": {"kind": "agent", "agent": "test-agent", "instructions": "go", "model": model,
                  "next": "f"},
            "f": {"kind": "finish"},
        }  # fmt: skip
        spec = parse_spec(
            {"schema": "daimon.workflow/v1", "name": "T", "start": "a", "nodes": nodes}
        )
        async with selector_host.sessions() as db:
            found = await preflight.provider_refusals(
                db, cast("Settings", None), _place(spec), "slack"
            )
        try:
            ran = (await selector_host.admit(None, step_model=model)).backend_revision.model
        except AdmissionDenied as denied:
            assert denied.cause == "model_unavailable", denied
            ran = None
        assert [r.reason for r in found] == ([] if offered else ["model_unavailable"]), found
        assert ran == (model if offered else None), "the run takes what publish takes"
