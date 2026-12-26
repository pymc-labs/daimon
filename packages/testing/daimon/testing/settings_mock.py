"""`Settings` stand-ins: a `MagicMock` with a real `features` mapping so feature resolution
reads deployment values, not mocks, and a real one with nothing set up."""

from __future__ import annotations

from unittest.mock import MagicMock, NonCallableMock

from daimon.core.config import (
    AllowedWorkspacesSettings,
    AnthropicSettings,
    DatabaseSettings,
    Settings,
)
from pydantic import PostgresDsn, SecretStr

#: The deployment values for the plain card, reactions and in-place answer, the older chat mode.
PLAIN_CARDS = {"status_reactions": "off", "card_timer": "off", "completion_pings": "off"}


def mock_settings(**features: str) -> MagicMock:
    """`Settings` stand-in; `features` are the deployment tier's values (`DAIMON_FEATURES__*`)."""
    settings = MagicMock()
    settings.features = dict(features)
    with_open_workspace_list(settings)
    return settings


def bare_settings() -> Settings:
    """A real `Settings` with only what validation needs: no integration is set up."""
    return Settings.model_validate(
        {
            "database": DatabaseSettings(url=PostgresDsn("postgresql+asyncpg://u:p@localhost/d")),
            "anthropic": AnthropicSettings(api_key=SecretStr("test")),
        }
    )


def with_open_workspace_list(settings: object) -> None:
    """Give a `MagicMock` settings stand-in the production default: no list of allowed
    workspaces. A bare mock would read as a list that names nobody."""
    if isinstance(settings, NonCallableMock) and not isinstance(
        settings.allowed_workspaces, AllowedWorkspacesSettings
    ):
        settings.allowed_workspaces = AllowedWorkspacesSettings()
