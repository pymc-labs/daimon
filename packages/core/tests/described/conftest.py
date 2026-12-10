"""Daimon's two servers, built once per test module with every setting that adds tools on."""

from collections.abc import Mapping, Sequence
from dataclasses import dataclass

import pytest_asyncio
from cryptography.fernet import Fernet
from daimon.adapters.mcp.hub.app import build_hub_app
from daimon.adapters.mcp.runtime import McpRuntime
from daimon.adapters.mcp.server import create_mcp_app
from daimon.core.config import (
    AnthropicSettings,
    ComputeSettings,
    CryptoSettings,
    DatabaseSettings,
    DataStoreSettings,
    DiscordSettings,
    GeminiSettings,
    GithubAppSettings,
    McpSettings,
    MicrosoftAccountsSettings,
    NotebookSettings,
    RepoMemorySettings,
    ReportHostSettings,
    Settings,
    SlackSettings,
    TeamsSettings,
    TurnSettings,
    WebSettings,
)
from daimon.core.extend import installed
from daimon.core.scope import DeploymentDefault
from fastmcp.server.auth.providers.jwt import StaticTokenVerifier
from fastmcp.tools import FunctionTool, Tool
from mux.testing.drivers.anthropic.ma import build_stub_anthropic
from pydantic import HttpUrl, PostgresDsn, SecretStr
from sqlalchemy.ext.asyncio import async_sessionmaker

PLACEHOLDER = "placeholder-not-a-secret"
TOOLS_PACKAGE = "daimon.adapters.mcp.tools."


@dataclass(frozen=True, slots=True)
class Registered:
    """Each server's tools: the tool's name to the family named after the module that
    registers it."""

    main: Mapping[str, str]
    hub: Mapping[str, str]


def _settings() -> Settings:
    """Every optional settings group that adds a tool, with placeholder values."""
    return Settings(
        _env_file=None,  # pyright: ignore[reportCallIssue]
        database=DatabaseSettings(url=PostgresDsn("postgresql+asyncpg://u:p@h/d")),
        anthropic=AnthropicSettings(api_key=SecretStr(PLACEHOLDER)),
        mcp=McpSettings(jwt_secret=SecretStr("a" * 32), public_url=HttpUrl("https://x/mcp")),
        crypto=CryptoSettings(keys=(SecretStr(Fernet.generate_key().decode()),)),
        turn=TurnSettings(channel_backends=True, agent_backends=True),
        discord=DiscordSettings(bot_token=SecretStr(PLACEHOLDER)),
        slack=SlackSettings(signing_secret=SecretStr(PLACEHOLDER), app_token=SecretStr("xapp-x")),
        teams=TeamsSettings(
            client_id="c",
            client_secret=SecretStr(PLACEHOLDER),
            tenant_id="00000000-0000-0000-0000-000000000002",
        ),
        microsoft_accounts=MicrosoftAccountsSettings(
            client_id="c",
            client_secret=SecretStr(PLACEHOLDER),
            tenant_id="00000000-0000-0000-0000-000000000001",
        ),
        notebook=NotebookSettings(
            host_url=HttpUrl("http://nb:8001"), admin_secret=SecretStr(PLACEHOLDER)
        ),
        report_host=ReportHostSettings(
            host_url=HttpUrl("http://rh:8002"), admin_secret=SecretStr(PLACEHOLDER)
        ),
        compute=ComputeSettings(enabled=True),
        github_app=GithubAppSettings(app_id="1", app_slug="x", private_key=SecretStr(PLACEHOLDER)),
        web=WebSettings(public_url=HttpUrl("https://web.example")),
        gemini=GeminiSettings(api_key=SecretStr(PLACEHOLDER)),
        repo_memory=RepoMemorySettings(enabled=True),
        data_store=DataStoreSettings(url=SecretStr("postgresql+asyncpg://data:p@h/d")),
    )


def _family(module: str) -> str:
    assert module.startswith(TOOLS_PACKAGE), (
        f"a tool registered outside the tools package: {module}"
    )
    return module.removeprefix(TOOLS_PACKAGE).split(".")[0]


#: Each installed add-on's tools: the add-on declares and describes them, not Daimon.
ADDON_TOOLS: frozenset[str] = frozenset(
    tool.name for family in installed().families for tool in family.tools
)


def _families(tools: Sequence[Tool]) -> dict[str, str]:
    """Each of Daimon's own tools by its family, an installed add-on's left out."""
    found: dict[str, str] = {}
    for tool in (tool for tool in tools if tool.name not in ADDON_TOOLS):
        assert isinstance(tool, FunctionTool), f"{tool.name} is not registered from a function"
        found[tool.name] = _family(tool.fn.__module__)
    return found


@pytest_asyncio.fixture(scope="module", loop_scope="session")
async def registered() -> Registered:
    """Registration only: no database connection and a stub model client."""
    settings, sessions, auth = _settings(), async_sessionmaker(), StaticTokenVerifier(tokens={})
    client = build_stub_anthropic()
    app = create_mcp_app(settings=settings, sessionmaker=sessions, auth=auth, anthropic=client)
    hub = build_hub_app(
        platform="discord",
        runtime=McpRuntime(
            session_factory=sessions,
            client=client,
            settings=settings,
            deployment_default=DeploymentDefault(environment_name=None),
        ),
        auth=auth,
        billing_config=None,
    )
    return Registered(
        main=_families(await app.state.mcp.local_provider.list_tools()),
        hub=_families(await hub.local_provider.list_tools()),
    )
