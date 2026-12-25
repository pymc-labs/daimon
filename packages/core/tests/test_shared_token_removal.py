"""Removing an agent's shared MCP token leaves no copy a later Claude turn can use."""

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
    SHARED_TOKEN_COPIES_WAIT,
    SHARED_TOKEN_COPY_MAY_REMAIN,
    McpVaultIds,
    forget_mirrored_mcp_token,
    remove_agent_mcp_token,
    resolve_agent_mcp_credentials,
    save_agent_mcp_credential,
    shared_token_refusal,
    sync_agent_mcp_credentials,
    sync_shared_mcp_credentials,
)
from daimon.core.anthropic_guard import ANTHROPIC_UNCONFIGURED_PLACEHOLDER
from daimon.core.config import McpSettings
from daimon.core.connector_relay import relay_url as connector_url
from daimon.core.headless_runner import StepTurn, run_turn
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.mcp_identity import relay_url as signed_server_url
from daimon.core.mcp_server_url import GITHUB_COPILOT_MCP_URL, github_router_url
from daimon.core.mcp_token_connect import connect_mcp_server_with_token
from daimon.core.mcp_vault import RELAY_METADATA_KEY
from daimon.core.tool_safety import OPEN_TOOL_SAFETY
from daimon.core.turn.unattended import StepTools
from daimon.core.turn_hold import TurnHold
from daimon.testing.crypto import make_fernet
from daimon.testing.factories import make_account
from daimon.testing.ma_models import ma_agent, ma_environment
from daimon.testing.mcp_sign_ins import SIGN_IN_URL, SignInVaults
from mux.testing.drivers.anthropic.ma import MARouter, list_response, sse_response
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

    async def remove(self) -> str | None:
        return await remove_agent_mcp_token(
            self.vaults.client(),
            **self.key(),
            mcp_server_url=SIGN_IN_URL + "/",
            public_url=_PUBLIC_URL,
        )

    async def remove_refused(self) -> str | None:
        """Remove it while Anthropic lists the vaults but refuses every delete."""
        self.vaults.refusing_deletes = True
        notice = await self.remove()
        self.vaults.refusing_deletes = False
        return notice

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
async def test_a_copy_the_removal_could_not_delete_goes_before_the_next_turn(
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

    assert await setting.remove_refused() == SHARED_TOKEN_COPIES_WAIT
    assert await resolve_agent_mcp_credentials(**setting.key(), fernet=setting.fernet) == (), (
        "Daimon's own token went first, so nothing hands it out again"
    )
    assert len(setting.copies()) == 1

    setting.vaults.calls = 0
    await turn(setting)
    assert set(setting.vaults.credentials) == own, "the copy is gone, Daimon's credential stays"
    assert setting.vaults.calls <= usual + 1, "it costs the delete and no other call"


async def test_a_removed_shared_token_leaves_no_copy(setting: Setting) -> None:
    await setting.save()
    for turn in _TURNS.values():
        await turn(setting)
    assert len(setting.copies()) == len(_TURNS), "each kind of turn keeps its own vault"
    others = {k for k, held in setting.vaults.credentials.items() if held not in setting.copies()}
    assert await setting.remove() is None, "nothing is left"
    assert set(setting.vaults.credentials) == others, "Daimon's own credentials stay"


async def test_with_no_anthropic_key_no_vault_is_asked(setting: Setting) -> None:
    await setting.save()
    keyless = setting.vaults.client().with_options(api_key=ANTHROPIC_UNCONFIGURED_PLACEHOLDER)
    left = await remove_agent_mcp_token(
        keyless, **setting.key(), mcp_server_url=SIGN_IN_URL, public_url=_PUBLIC_URL
    )
    assert (left, setting.vaults.calls) == (None, 0), "with no key there is no vault to ask"
    assert await resolve_agent_mcp_credentials(**setting.key(), fernet=setting.fernet) == ()


_STAMP = {METADATA_VERSION_KEY: "v1"}


@pytest.mark.parametrize(
    ("url", "marks", "goes"),
    [
        pytest.param(SIGN_IN_URL, _STAMP, True, id="a stamped copy"),
        pytest.param(SIGN_IN_URL, {}, True, id="a copy or a pasted token from before the stamp"),
        pytest.param(SIGN_IN_URL, {"daimon_chat_identity": "v3"}, False, id="a chat credential"),
        pytest.param(SIGN_IN_URL, {RELAY_METADATA_KEY: "true"}, False, id="a relay credential"),
        pytest.param(
            SIGN_IN_URL, _STAMP | {"daimon_door": "true"}, False, id="Daimon's mark beside a stamp"
        ),
        pytest.param(GITHUB_COPILOT_MCP_URL, {}, False, id="GitHub, from the person's repo access"),
        pytest.param(GITHUB_COPILOT_MCP_URL, _STAMP, True, id="GitHub, a stamped copy"),
        pytest.param(_PUBLIC_URL, {}, False, id="Daimon's own server"),
        pytest.param(signed_server_url(_PUBLIC_URL, "ledger"), {}, False, id="a signed server"),
        pytest.param(connector_url(_PUBLIC_URL, "crm"), {}, False, id="a relayed connector"),
        pytest.param(github_router_url(_PUBLIC_URL), {}, False, id="Daimon's GitHub address"),
    ],
)
async def test_a_removal_deletes_copies_and_no_credential_daimon_makes_itself(
    setting: Setting, url: str, marks: dict[str, str], goes: bool
) -> None:
    held = setting.vaults.hold(
        setting.account_id, setting.agent_id, url, kind="static_bearer", metadata=marks
    )
    failed = await forget_mirrored_mcp_token(
        setting.vaults.client(), **setting.key(), mcp_server_url=url, public_url=_PUBLIC_URL
    )
    assert failed == {}
    assert (held not in setting.vaults.credentials) is goes


@pytest.mark.parametrize("why", ["a copy has no stamp", "a vault is not read", "no list"])
async def test_the_removal_promises_a_clean_up_only_when_it_will_happen(
    setting: Setting, why: str
) -> None:
    """Only a stamped copy goes at a later turn; for any other, the person has to act."""
    await setting.save()
    await setting.turn()
    if why == "a copy has no stamp":
        setting.vaults.hold(uuid.uuid4(), setting.agent_id, kind="static_bearer")
        assert await setting.remove_refused() == SHARED_TOKEN_COPY_MAY_REMAIN
        return
    if why == "a vault is not read":
        setting.vaults.refused = set(setting.vaults.vaults)
    else:
        setting.vaults.refusing = True
    assert await setting.remove() == SHARED_TOKEN_COPY_MAY_REMAIN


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
    assert await setting.remove_refused() == SHARED_TOKEN_COPIES_WAIT
    await step("ses_1")
    assert sent == [1, 0], "the copy is gone before the second step's message is sent"
    assert list(vault_ids.values()) == opened, "the vault is remembered for the next step"
    setting.vaults.calls = 0
    await step("ses_1", resume=True)
    assert setting.vaults.calls == 0, "a turn already under way is only listened to again"
    agent.mcp_servers.clear()
    await step("ses_1")
    assert (len(sent), setting.vaults.calls) == (3, 0), "no server of its own, so no vault work"


async def test_a_token_pasted_in_a_chat_form_leaves_a_copy_that_a_turn_can_clear(
    setting: Setting,
) -> None:
    """The person who pastes the token has a copy before their first turn."""
    agent = ma_agent(
        id="ag_docs",
        name="docs-bot",
        tenant_id=setting.tenant_id,
        mcp_servers=[{"name": "docs", "type": "url", "url": SIGN_IN_URL}],
    )
    setting.agent_id = derive_agent_uuid(tenant_id=setting.tenant_id, ma_agent_id="ag_docs")
    setting.vaults.router.add_agent_list(agent)
    setting.vaults.router.add_agent(agent)
    body = agent.model_dump(mode="json")
    setting.vaults.router.add(
        "POST", "/v1/agents/ag_docs", lambda _r, _m: httpx.Response(200, json=body)
    )
    await connect_mcp_server_with_token(
        setting.vaults.client(),
        **setting.key(),
        fernet=setting.fernet,
        account_id=setting.account_id,
        server_name="docs",
        door_names=frozenset(),
        mcp_server_url=SIGN_IN_URL,
        token="pasted",
        replace_allowed=True,
        jwt_secret=b"x" * 32,
        public_url=_PUBLIC_URL,
        now=datetime.now(UTC),
    )
    (copy,) = setting.copies()
    await setting.turn()
    assert setting.copies() == [copy], "it is current, so the turn does not write it again"
    assert await setting.remove_refused() == SHARED_TOKEN_COPIES_WAIT
    await setting.turn()
    assert setting.copies() == [], "the next turn clears it"


async def test_a_vault_that_goes_while_it_is_read_counts_as_cleared(setting: Setting) -> None:
    listed = SignInVaults()
    listed.hold(setting.account_id, setting.agent_id, kind="static_bearer")
    router = MARouter()  # the first route that matches answers: it still lists the vault
    router.add("GET", "/v1/vaults", lambda _r, _m: list_response(list(listed.vaults.values())))
    setting.vaults = SignInVaults(router)
    assert await setting.remove() is None, "nothing is left in it"
    assert setting.vaults.calls == 1, "it asked for the credentials of a vault that is gone"


@pytest.mark.parametrize(
    ("name", "url", "takes"),
    [
        ("docs", SIGN_IN_URL, True),
        ("github", GITHUB_COPILOT_MCP_URL, True),
        ("daimon-mcp", _PUBLIC_URL, False),
        ("daimon-mcp", SIGN_IN_URL, False),
        ("another-name", _PUBLIC_URL + "/", False),
        ("ledger", signed_server_url(_PUBLIC_URL, "ledger"), False),
        ("ledger", "https://daimon.example/MCP-IDENTITY/ledger?v=1", False),
        ("crm", connector_url(_PUBLIC_URL, "crm"), False),
        ("crm", "https://DAIMON.example/mcp/x/../connectors/crm/?v=1", False),
        ("router", github_router_url(_PUBLIC_URL), False),
        ("notes", "https://daimon.example/mcp-identity-notes/mcp", True),
    ],
)
def test_a_server_daimon_signs_in_to_takes_no_shared_token(
    name: str, url: str, takes: bool
) -> None:
    refusal = shared_token_refusal(
        server_name=name, url=url, public_url=_PUBLIC_URL, door_names=frozenset()
    )
    assert (refusal is None) is takes
    if refusal is not None:
        assert refusal.startswith("Daimon signs in to this server itself"), "plain words, no code"
