"""What an open /privacy panel shows, and the core preview types for adapter-side imports."""

from __future__ import annotations

import uuid
from dataclasses import dataclass

from daimon.adapters.discord.runtime import DiscordRuntime
from daimon.core.privacy import PurgePreview, PurgePreviewRow

import discord

__all__ = ["HeldAccount", "PrivacyPanel", "PurgePreview", "PurgePreviewRow"]

_NAMES_SHOWN = 10


@dataclass(frozen=True)
class HeldAccount:
    """One account of the person's. Deleting it deletes it in every one of its servers."""

    account_id: uuid.UUID
    #: A server where the person is this account; the purge checks that they still are.
    tenant_id: uuid.UUID
    #: Every workspace the account reaches, and the servers' names. Read in a direct
    #: message only: in a server the panel is about the server it is in.
    tenant_ids: frozenset[uuid.UUID] = frozenset()
    servers: tuple[str, ...] = ()

    def where(self, *, bold: bool = False) -> str:
        """The servers in a sentence, "Acme and Beta"; empty in a server."""
        mark = "**" if bold else ""
        names = [
            f"{mark}{discord.utils.escape_markdown(name, ignore_links=False)}{mark}"
            for name in self.servers[:_NAMES_SHOWN]
        ]
        if hidden := len(self.servers) - len(names):
            names.append(f"{hidden} more")
        return " and ".join(filter(None, (", ".join(names[:-1]), *names[-1:])))


@dataclass(frozen=True)
class PrivacyPanel:
    """The panel's person, the accounts to choose from and the one it is on."""

    runtime: DiscordRuntime
    user_id: int
    user_name: str
    #: Where it was opened; None in a direct message.
    guild_id: int | None
    chosen: HeldAccount
    accounts: tuple[HeldAccount, ...] = ()
    monitored: bool = False
    providers: tuple[str, ...] = ()

    @property
    def bot_name(self) -> str:
        return bot_name(self.runtime)


def bot_name(runtime: DiscordRuntime) -> str:
    chat = runtime.settings.discord
    return "daimon" if chat is None else chat.bot_display_name
