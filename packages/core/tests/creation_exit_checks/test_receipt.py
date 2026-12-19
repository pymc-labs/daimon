"""Replay projection faults from the scripted SDK 200 replies."""

import inspect
import uuid

import httpx
import pytest
from daimon.core import session_ports_compat as compat
from mux.drivers.anthropic import single_attempt_mutation
from mux.testing.drivers.anthropic.ma_transport import ScriptedReply, ScriptedTransport
from pydantic import ValidationError

IDENTITY = {
    "daimon_tenant": str(uuid.UUID(int=1)),
    "daimon_account": str(uuid.UUID(int=2)),
    "daimon_chat_session_id": str(uuid.UUID(int=3)),
}


@pytest.mark.asyncio
@pytest.mark.parametrize("mutation", ["origin", "version"])
@pytest.mark.parametrize("repository", [False, True], ids=["direct", "credential"])
async def test_identity_arrives_before_projection_failure(mutation, repository):
    transport = ScriptedTransport()
    reply = {
        "id": "sess_1",
        "type": "session",
        "status": "idle",
        "environment_id": "env_1",
        "metadata": {
            **IDENTITY,
            "daimon_channel": "channel-1",
            "daimon_thread": ["thread-1"] if mutation == "origin" else "thread-1",
        },
        "agent": {
            "type": "agent",
            "id": "ag_1",
            "name": "agent-1",
            "version": -1 if mutation == "version" else 1,
            "tools": [],
            "mcp_servers": [],
        },
        "vault_ids": ["vlt_receiver", "vlt_caller"],
        "future_field": {"kept": True},
    }
    transport.queue(ScriptedReply("POST", "/v1/sessions", httpx.Response(200, json=reply)))
    run = compat.create_session_record
    seen = []
    error = None
    # The same evidence assertion runs on the original ordinary entry before the callback exists.
    options = (
        {"on_receipt": seen.append} if "on_receipt" in inspect.signature(run).parameters else {}
    )
    resources = {
        "type": "github_repository",
        "url": "https://github.com/example/repo",
        "authorization_token": "offline-credential",
    }
    async with transport.client() as client:
        with single_attempt_mutation():
            try:
                await run(
                    client,
                    agent={
                        "type": "agent_with_overrides",
                        "id": "ag_1",
                        "mcp_servers": [],
                        "tools": [],
                    },
                    environment_id="env_1",
                    scope=compat.session_scope(
                        tenant_id=uuid.UUID(int=1),
                        account_id=uuid.UUID(int=2),
                        call_site="test:session-evidence",
                    ),
                    metadata={
                        **IDENTITY,
                        "daimon_channel": "channel-1",
                        "daimon_thread": "thread-1",
                    },
                    resources=[resources] if repository else None,
                    vault_ids=["vlt_receiver", "vlt_caller"],
                    **options,
                )
            except Exception as failure:
                error = failure
    transport.assert_consumed()
    assert len(transport.requests) == 1
    request = transport.requests[0].json()
    if repository:
        assert request["resources"] == [resources]
    else:
        assert "resources" not in request
    if isinstance(error, ValidationError):
        print([(item["loc"], item["type"]) for item in error.errors()])
    assert [receipt.session_id for receipt in seen] == ["sess_1"], (
        "matching identity must reach the ownership check"
    )
    receipt = seen[0]
    assert (receipt.tenant, receipt.account, receipt.grant) == tuple(IDENTITY.values())
    assert type(error) is compat.SessionProjectionError
    assert str(error) == "session projection failed"
