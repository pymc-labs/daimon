"""`daimon run` brings the session's vault up to date before its message goes out."""

from __future__ import annotations

import json
import uuid
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from typing import Any

import httpx
import pytest
from cryptography.fernet import Fernet
from daimon.adapters.cli.run import command
from daimon.adapters.cli.runtime import CliRuntime
from daimon.core.agent_mcp_credentials import METADATA_VERSION_KEY
from daimon.core.config import CryptoSettings, McpSettings, Settings
from daimon.core.defaults.metadata import MA_METADATA_KEY_ACCOUNT, MA_METADATA_KEY_TENANT
from daimon.core.github_credentials import build_multifernet
from daimon.core.ma_identity import derive_agent_uuid, derive_tenant_uuid
from daimon.core.stores.identity import get_or_create_cli_principal
from daimon.core.stores.tenants import get_tenant
from daimon.testing.factories import make_account
from daimon.testing.ma_models import ma_agent
from daimon.testing.mcp_sign_ins import SignInVaults
from daimon.testing.server_keys import save_agent_mcp_credential
from mux.testing.drivers.anthropic.ma import MARouter, sse_response
from mux.testing.drivers.anthropic.ma_models import ma_session
from pydantic import HttpUrl, SecretStr
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from packages.adapters.cli.tests.run.conftest import LOCAL_USER, RuntimeFactory

_SESSION, _AGENT = "ses_cli", "ag_cli"
_TENANT = derive_tenant_uuid(platform="cli", workspace_id="local")
_AGENT_ID = derive_agent_uuid(tenant_id=_TENANT, ma_agent_id=_AGENT)
_REMOVED, _KEPT = "https://docs.example/mcp", "https://wiki.example/mcp"


class _World:
    """An existing session whose person's vault still holds a removed token's copy."""

    def __init__(self) -> None:
        self.metadata: dict[str, str] = {}
        self.sent: list[list[str]] = []
        router = MARouter()
        router.add("GET", rf"/v1/sessions/{_SESSION}$", self._session)
        router.add("POST", rf"/v1/sessions/{_SESSION}$", self._session)
        router.add("GET", rf"/v1/sessions/{_SESSION}/events/stream$", self._stream)
        router.add("POST", rf"/v1/sessions/{_SESSION}/events$", self._send)
        self.vaults = SignInVaults(router)

    def _session(self, _request: httpx.Request, _match: Any) -> httpx.Response:
        servers = [
            {"type": "url", "name": name, "url": url}
            for name, url in (("docs", _REMOVED), ("wiki", _KEPT))
        ]
        session = ma_session(
            id=_SESSION,
            agent=ma_agent(id=_AGENT, mcp_servers=servers),
            status="idle",
            metadata=self.metadata,
            vault_ids=list(self.vaults.vaults),
        )
        return httpx.Response(200, json=session.model_dump(mode="json"))

    def _stream(self, _request: httpx.Request, _match: Any) -> httpx.Response:
        text = [{"type": "text", "text": "ok"}]
        return sse_response(
            [
                {"id": "evt_msg", "type": "agent.message", "content": text},
                {
                    "id": "evt_end",
                    "type": "session.status_idle",
                    "stop_reason": {"type": "end_turn"},
                },
            ]
        )

    def _send(self, request: httpx.Request, _match: Any) -> httpx.Response:
        assert [e["type"] for e in json.loads(request.content)["events"]] == ["user.message"]
        self.sent.append(self.shared_urls())
        return httpx.Response(200, json={"data": None})

    def shared_urls(self) -> list[str]:
        """The servers whose shared token the vaults hold a copy of."""
        return sorted(
            c["auth"]["mcp_server_url"]
            for c in self.vaults.credentials.values()
            if METADATA_VERSION_KEY in c["metadata"]
        )


async def _run(
    world: _World,
    factory: async_sessionmaker[AsyncSession],
    make_rt: RuntimeFactory,
    monkeypatch: pytest.MonkeyPatch,
) -> int:
    key = SecretStr(Fernet.generate_key().decode())
    rt = make_rt(world.vaults.client())
    mcp = McpSettings(
        public_url=HttpUrl("https://daimon.example/mcp"), jwt_secret=SecretStr("s" * 32)
    )
    settings = rt.settings.model_copy(update={"mcp": mcp, "crypto": CryptoSettings(keys=[key])})
    object.__setattr__(rt, "settings", settings)
    await save_agent_mcp_credential(
        sessionmaker=factory,
        fernet=build_multifernet([key.get_secret_value()]),
        tenant_id=_TENANT,
        agent_id=_AGENT_ID,
        mcp_server_url=_KEPT,
        plaintext_token="shared",
    )

    @asynccontextmanager
    async def runtime(_settings: Settings) -> AsyncIterator[CliRuntime]:
        yield rt

    monkeypatch.setattr(command, "build_runtime", runtime)
    return await command._run_with_defaults(settings, _SESSION, "hi")  # pyright: ignore[reportPrivateUsage]


@pytest.mark.parametrize("owner", ["the operator", "the operator, unstamped", "someone else"])
async def test_run_clears_the_copy_of_a_removed_token_before_the_message(
    owner: str,
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    make_rt: RuntimeFactory,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The notice after a removal promises this for every session on Claude."""
    principal = await get_or_create_cli_principal(db_session, tenant_id=_TENANT, os_user=LOCAL_USER)
    account_id = principal.account_id
    if owner == "someone else":
        tenant = await get_tenant(db_session, _TENANT)
        assert tenant is not None
        account_id = (await make_account(db_session, tenant=tenant)).id
    await db_session.commit()
    world = _World()
    if owner != "the operator, unstamped":
        world.metadata = {
            MA_METADATA_KEY_ACCOUNT: str(account_id),
            MA_METADATA_KEY_TENANT: str(_TENANT),
        }
    world.vaults.hold(
        account_id,
        _AGENT_ID,
        _REMOVED,
        kind="static_bearer",
        metadata={METADATA_VERSION_KEY: "v1"},
    )

    assert await _run(world, db_session_factory, make_rt, monkeypatch) == 0

    assert world.sent == [[_KEPT]]
    assert len(world.vaults.vaults) == 1


async def test_run_sends_nothing_while_the_copy_cannot_be_cleared(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    make_rt: RuntimeFactory,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    principal = await get_or_create_cli_principal(db_session, tenant_id=_TENANT, os_user=LOCAL_USER)
    await db_session.commit()
    world = _World()
    world.vaults.hold(
        principal.account_id,
        _AGENT_ID,
        _REMOVED,
        kind="static_bearer",
        metadata={METADATA_VERSION_KEY: "v1"},
    )
    world.vaults.refusing_deletes = True

    assert await _run(world, db_session_factory, make_rt, monkeypatch) == 1

    assert world.sent == []
    last = json.loads(capsys.readouterr().out.splitlines()[-1])
    assert last["error"]["kind"] == "upstream"


@pytest.mark.parametrize("elsewhere", [False, True], ids=["deleted", "in-another-workspace"])
async def test_run_makes_no_vault_for_an_account_that_is_not_here(
    elsewhere: bool,
    db_session_factory: async_sessionmaker[AsyncSession],
    make_rt: RuntimeFactory,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    world = _World()
    gone = world.vaults.add_vault({"display_name": "kept only so the session names one"})
    account_id = uuid.uuid4()
    if elsewhere:
        async with db_session_factory.begin() as db:
            await make_account(db, id=account_id)
    world.metadata = {MA_METADATA_KEY_ACCOUNT: str(account_id)}

    assert await _run(world, db_session_factory, make_rt, monkeypatch) == 0

    assert world.sent == [[]]
    assert list(world.vaults.vaults) == [gone["id"]]
    assert world.vaults.calls == 0
