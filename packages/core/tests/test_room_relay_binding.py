"""Check whether a Discord room routine can mount an unplaced relay credential."""

import datetime as dt
import json
import uuid
from typing import Any

import httpx
import jwt
import pytest
from daimon.core.config import DatabaseSettings, McpIdentitySettings, McpSettings, Settings
from daimon.core.headless_runner import StepTurn, run_turn
from daimon.core.lead_intake_execution import WorkflowExecution, current_intake_execution
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.mcp_identity import RELAY_CLAIM, RelayBinding, parse_relay_claim
from daimon.core.rule_views import RoutineOrigin
from daimon.core.tool_safety import OPEN_TOOL_SAFETY
from daimon.core.turn.unattended_capabilities import StepTools
from daimon.testing.ma_models import ma_agent
from mux.testing.drivers.anthropic.ma import MARouter, build_fake_anthropic, sse_response
from pydantic import HttpUrl, PostgresDsn, SecretStr
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from .test_headless_runner import (
    _fake_session_json,
    _idle_events,
    _register_agent_environment_routes,
)
from .test_session_preparation import _FakeVaults
from .turn_io_support import HeadlessIdentity


@pytest.mark.parametrize("auth", ["bearer", "signed"])
@pytest.mark.parametrize("workflow", [False, True], ids=["routine", "workflow"])
async def test_discord_room_run_mounts_a_locatable_relay_credential(
    headless_identity: HeadlessIdentity,
    db_session_factory: async_sessionmaker[AsyncSession],
    auth: str,
    workflow: bool,
) -> None:
    public_url = "https://daimon.example/mcp"
    relay_url = "https://daimon.example/mcp-identity/records"
    secret = "local synthetic session key".ljust(32)
    settings = Settings(
        database=DatabaseSettings(url=PostgresDsn("postgresql+asyncpg://test@localhost/test")),
        mcp=McpSettings(public_url=HttpUrl(public_url), jwt_secret=SecretStr(secret)),
        mcp_identity=McpIdentitySettings.model_validate(
            {
                "servers": [
                    {
                        "name": "records",
                        "url": "https://tools.example/mcp",
                        "auth": auth,
                        "agents": ["test-agent"],
                        "workspaces": ["discord:7000"],
                        "channel_scoped": False,
                        **(
                            {"issuer": "example", "audience": "records"} if auth == "signed" else {}
                        ),
                    }
                ],
            }
        ),
    )
    agent = ma_agent(
        id="agent_x",
        name="test-agent",
        created_at=dt.datetime.now(dt.UTC),
        mcp_servers=[{"type": "url", "name": "records", "url": relay_url}],
        tools=[
            {
                "type": "mcp_toolset",
                "mcp_server_name": "records",
                "default_config": {"enabled": True, "permission_policy": {"type": "always_allow"}},
                "configs": [],
            }
        ],
    )
    vaults, router = _FakeVaults(), MARouter()
    requests: list[dict[str, Any]] = []

    def create(request: httpx.Request, _match: object) -> httpx.Response:
        requests.append(json.loads(request.content))
        return httpx.Response(200, json=_fake_session_json())

    router.add("POST", r"/v1/sessions$", create)
    router.add(
        "POST", r"/v1/sessions/[^/]+/events$", lambda *_: httpx.Response(200, json={"data": None})
    )
    router.add(
        "GET", r"/v1/sessions/[^/]+$", lambda *_: httpx.Response(200, json=_fake_session_json())
    )
    events = [event.model_dump(mode="json") for event in _idle_events()]
    router.add("GET", r"/v1/sessions/[^/]+/events/stream$", lambda *_: sse_response(events))
    router.add(
        "GET",
        r"/v1/agents/[^/]+",
        lambda *_: httpx.Response(200, json=agent.model_dump(mode="json")),
    )
    _register_agent_environment_routes(router)

    def send(request: httpx.Request) -> httpx.Response:
        if request.url.path.startswith("/v1/vaults"):
            return vaults.handler(request)
        return router.dispatch(request)

    run = uuid.uuid4()
    execution = uuid.uuid4()

    async def on_session(_id: str) -> None:
        pass

    step = (
        StepTurn(
            tools=StepTools(frozenset()),
            decide=lambda base: base,
            workflow_run_id=run,
            workflow_step_id=uuid.uuid4(),
            on_session=on_session,
        )
        if workflow
        else None
    )
    fire = current_intake_execution.set(
        WorkflowExecution(run, execution) if workflow else (run, execution)
    )
    try:
        async with build_fake_anthropic(send) as client:
            await run_turn(
                anthropic=client,
                agent_id=agent.id,
                environment_id="env_x",
                trigger_message="Summarize records",
                origin="routine",
                platform="discord",
                tenant_id=headless_identity.tenant_id,
                account_id=headless_identity.account_id,
                agent_uuid=derive_agent_uuid(
                    tenant_id=headless_identity.tenant_id,
                    ma_agent_id=agent.id,
                ),
                mcp_settings=settings.mcp,
                feature_settings=settings,
                session_factory=db_session_factory,
                tool_safety=OPEN_TOOL_SAFETY,
                runs_as_user="42",
                routine_id=None if workflow else run,
                routine_destination=None if workflow else "channel:7001:",
                step=step,
                origin_place=RoutineOrigin(
                    "7001", None, frozenset(), "routine:test", reads_inside=True
                ),
            )
    finally:
        current_intake_execution.reset(fire)

    [opened] = requests
    [slot] = [
        credential
        for vault in opened["vault_ids"]
        for credential in vaults.credentials[vault]
        if credential["auth"]["mcp_server_url"] == relay_url
    ]
    claims = jwt.decode(
        slot["auth"]["token"], secret, algorithms=["HS256"], options={"verify_aud": False}
    )
    binding = parse_relay_claim(claims[RELAY_CLAIM])
    assert binding == RelayBinding(
        agent.name,
        routine_id=None if workflow else run,
        workflow_run_id=run if workflow else None,
        owner="42",
        destination=None if workflow else "channel:7001:",
        execution=execution,
    )
