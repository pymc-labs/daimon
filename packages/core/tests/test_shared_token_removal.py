"""An agent's shared MCP token that is gone leaves no copy a later Claude turn can use."""

from __future__ import annotations

import json
import re
import uuid
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Any
from unittest.mock import AsyncMock

import httpx
import pytest
from cryptography.fernet import MultiFernet
from daimon.core.agent_mcp_credentials import (
    METADATA_VERSION_KEY,
    McpVaultIds,
    sync_agent_mcp_credentials,
    sync_shared_mcp_credentials,
)
from daimon.core.config import McpSettings
from daimon.core.headless_runner import StepTurn, run_turn
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.mcp_vault import RELAY_METADATA_KEY
from daimon.core.stores import agent_mcp_credentials
from daimon.core.tool_safety import OPEN_TOOL_SAFETY
from daimon.core.turn.unattended import StepTools
from daimon.core.turn_hold import TurnHold
from daimon.testing.crypto import make_fernet
from daimon.testing.factories import make_account
from daimon.testing.ma_models import ma_agent, ma_environment
from daimon.testing.mcp_sign_ins import SIGN_IN_URL, SignInVaults
from daimon.testing.server_keys import save_agent_mcp_credential
from mux.testing.drivers.anthropic.ma import list_response, sse_response
from mux.testing.drivers.anthropic.ma_models import ma_session
from pydantic import HttpUrl, SecretStr
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

_PUBLIC_URL = "https://daimon.example/mcp"
_SLACK_TURN = uuid.uuid4()


@dataclass
class Setting:
    """One agent with a shared token, and the people whose Claude turns copy it."""

    sessions: async_sessionmaker[AsyncSession]
    tenant_id: uuid.UUID
    account_id: uuid.UUID
    fernet: MultiFernet = field(default_factory=make_fernet)
    vaults: SignInVaults = field(default_factory=SignInVaults)
    agent_id: uuid.UUID = field(default_factory=uuid.uuid4)

    def key(self) -> dict[str, Any]:
        return {
            "sessionmaker": self.sessions,
            "tenant_id": self.tenant_id,
            "agent_id": self.agent_id,
        }

    async def save(self) -> None:
        await save_agent_mcp_credential(
            **self.key(), fernet=self.fernet, mcp_server_url=SIGN_IN_URL, plaintext_token="shared"
        )

    async def remove(self) -> None:
        """What a server that becomes a connection does to the token: Daimon's own row goes."""
        async with self.sessions.begin() as session:
            assert await agent_mcp_credentials.delete_credential(
                session,
                tenant_id=self.tenant_id,
                agent_id=self.agent_id,
                mcp_server_url=SIGN_IN_URL,
            )

    async def turn(
        self, hold: TurnHold | None = None, slack_turn_context_id: uuid.UUID | None = None
    ) -> None:
        """What a reused conversation does to the person's vault before each Claude turn."""
        await sync_agent_mcp_credentials(
            self.vaults.client(),
            **self.key(),
            fernet=self.fernet,
            account_id=self.account_id,
            jwt_secret=b"x" * 32,
            public_url=_PUBLIC_URL,
            now=datetime.now(UTC),
            hold=hold,
            slack_turn_context_id=slack_turn_context_id,
        )

    async def shared_thread_turn(self) -> None:
        await sync_shared_mcp_credentials(
            self.vaults.client(), **self.key(), fernet=self.fernet, owner=self.agent_id
        )

    def copies(self) -> list[dict[str, Any]]:
        return [
            held
            for held in self.vaults.credentials.values()
            if held["auth"]["mcp_server_url"] == SIGN_IN_URL
        ]


@pytest.fixture
async def setting(
    db_session: AsyncSession, committing_sessionmaker: async_sessionmaker[AsyncSession]
) -> Setting:
    account = await make_account(db_session)
    await db_session.commit()
    return Setting(committing_sessionmaker, account.tenant_id, account.id)


_TURNS: dict[str, Callable[[Setting], Awaitable[None]]] = {
    "a person's turn": lambda s: s.turn(),
    "a held turn": lambda s: s.turn(hold=TurnHold("discord", "channel", True)),
    "a private Slack turn": lambda s: s.turn(slack_turn_context_id=_SLACK_TURN),
    "a shared thread's turn": lambda s: s.shared_thread_turn(),
}


@pytest.mark.parametrize("kind", _TURNS)
async def test_a_copy_of_a_token_that_is_gone_goes_before_the_next_turn(
    setting: Setting, kind: str
) -> None:
    turn = _TURNS[kind]
    await setting.save()
    await turn(setting)
    assert len(setting.copies()) == 1, "the turn copied the shared token"
    setting.vaults.calls = 0
    await turn(setting)
    usual = setting.vaults.calls
    own = {k for k, held in setting.vaults.credentials.items() if held not in setting.copies()}

    await setting.remove()
    assert len(setting.copies()) == 1

    setting.vaults.calls = 0
    await turn(setting)
    assert set(setting.vaults.credentials) == own, "the copy is gone, Daimon's credential stays"
    assert setting.vaults.calls <= usual + 1, "it costs the delete and no other call"


@pytest.mark.parametrize(
    ("marks", "goes"),
    [
        pytest.param({METADATA_VERSION_KEY: "v1"}, True, id="a stamped copy"),
        pytest.param({}, False, id="a token from before the stamp"),
        pytest.param({"daimon_chat_identity": "v3"}, False, id="a chat credential"),
        pytest.param({RELAY_METADATA_KEY: "true"}, False, id="a relay credential"),
        pytest.param(
            {METADATA_VERSION_KEY: "v1", "daimon_door": "true"}, False, id="another mark beside it"
        ),
    ],
)
async def test_a_turn_deletes_only_copies_it_can_tell(
    setting: Setting, marks: dict[str, str], goes: bool
) -> None:
    await setting.turn()
    held = setting.vaults.hold(
        setting.account_id, setting.agent_id, kind="static_bearer", metadata=marks
    )
    await setting.turn()
    assert (held not in setting.vaults.credentials) is goes


async def test_a_workflow_step_that_continues_a_session_clears_a_leftover_copy(
    setting: Setting,
) -> None:
    """A run's later step drives the session an earlier step opened, in the same vaults."""
    server = {"name": "docs", "type": "url", "url": SIGN_IN_URL}
    agent = ma_agent(
        id="ag_docs", name="docs-bot", tenant_id=setting.tenant_id, mcp_servers=[server]
    )
    setting.agent_id = derive_agent_uuid(tenant_id=setting.tenant_id, ma_agent_id="ag_docs")
    router, sent = setting.vaults.router, list[int]()
    router.add_agent(agent)
    router.add_environment(ma_environment(id="env_1", name="env"))
    opened: list[str] = []

    def session(request: httpx.Request, _m: re.Match[str]) -> httpx.Response:
        if request.url.path == "/v1/sessions":
            opened.extend(json.loads(request.content)["vault_ids"])
        found = ma_session(id="ses_1", agent=agent, environment_id="env_1", vault_ids=opened)
        return httpx.Response(200, json=found.model_dump(mode="json"))

    def send(_r: httpx.Request, _m: re.Match[str]) -> httpx.Response:
        sent.append(len(setting.copies()))
        return httpx.Response(200, json={})

    for method, path in (("POST", "/v1/sessions"), ("GET", "/v1/sessions/ses_1")):
        router.add(method, path, session)
    router.add("POST", "/v1/sessions/ses_1", session)
    router.add("POST", "/v1/sessions/ses_1/events", send)
    done = {
        "id": "evt_1",
        "type": "session.status_idle",
        "processed_at": "2026-04-01T12:00:00Z",
        "stop_reason": {"type": "end_turn"},
    }
    router.add("GET", "/v1/sessions/ses_1/events/stream", lambda _r, _m: sse_response([done]))
    router.add("GET", "/v1/sessions/ses_1/events", lambda _r, _m: list_response([done]))

    vault_ids: McpVaultIds = {}

    async def step(session_id: str | None, *, resume: bool = False) -> None:
        await run_turn(
            anthropic=setting.vaults.client(),
            agent_id="ag_docs",
            environment_id="env_1",
            trigger_message="brief",
            tenant_id=setting.tenant_id,
            account_id=setting.account_id,
            agent_uuid=setting.agent_id,
            session_factory=setting.sessions,
            fernet=setting.fernet,
            mcp_settings=McpSettings(
                jwt_secret=SecretStr("x" * 32), public_url=HttpUrl(_PUBLIC_URL)
            ),
            tool_safety=OPEN_TOOL_SAFETY,
            session_id=session_id,
            mcp_vault_ids=vault_ids,
            step=StepTurn(
                tools=StepTools(),
                decide=lambda base: base,
                workflow_run_id=uuid.uuid4(),
                workflow_step_id=uuid.uuid4(),
                on_session=AsyncMock(return_value=None),
                resume=resume,
            ),
        )

    await setting.save()
    await step(None)
    await setting.remove()
    await step("ses_1")
    assert sent == [1, 0], "the copy is gone before the second step's message is sent"
    assert list(vault_ids.values()) == opened, "the vault is remembered for the next step"
    setting.vaults.calls = 0
    await step("ses_1", resume=True)
    assert setting.vaults.calls == 0, "a turn already under way is only listened to again"
    agent.mcp_servers.clear()
    await step("ses_1")
    assert (len(sent), setting.vaults.calls) == (3, 0), "no server of its own, so no vault work"
