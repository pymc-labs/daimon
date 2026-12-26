"""Which workspaces this deployment may set up or bring back.

`DAIMON_ALLOWED_WORKSPACES__*` lists them, one list per platform. A list that is not
set allows everyone. The rule is enforced inside `provision_tenant` and
`set_provision_status(clear_archive=True)`, the two functions that create a workspace
or clear its archive, so a new way in cannot forget it. A live workspace that is not
listed is never touched: only a new, archived or retired one is refused.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import TYPE_CHECKING

from daimon.core.errors import DaimonError

if TYPE_CHECKING:
    from daimon.core.config import Settings
    from daimon.core.stores.domain import TenantRow


class WorkspaceNotAllowed(DaimonError):
    """The workspace is not on this deployment's list of allowed workspaces.

    An internal error: each adapter says what it says (the Slack install page words it,
    Discord and Teams stay silent), so this carries nothing a person would read.
    """

    def __init__(self, *, platform: str, workspace_id: str) -> None:
        super().__init__(f"{platform} workspace is not on the allowed list")
        self.platform = platform
        self.workspace_id = workspace_id


@dataclass(frozen=True)
class AllowedWorkspaces:
    """The lists, as sets. None means the platform's list is not set."""

    discord: frozenset[str] | None = None
    slack: frozenset[str] | None = None
    teams: frozenset[str] | None = None

    @classmethod
    def of(cls, settings: Settings) -> AllowedWorkspaces:
        listed = settings.allowed_workspaces
        return cls(
            discord=None if listed.discord is None else frozenset(listed.discord),
            slack=None if listed.slack is None else frozenset(listed.slack),
            teams=None if listed.teams is None else frozenset(listed.teams),
        )

    def restricts(self, platform: str) -> bool:
        return self._list(platform) is not None

    def allows(self, platform: str, workspace_id: str) -> bool:
        listed = self._list(platform)
        return listed is None or workspace_id in listed

    def refuses(
        self, platform: str, workspace_id: str, *, archived: bool, retired: bool = False
    ) -> bool:
        """Whether the list refuses a workspace that is `archived` (or has no row at all:
        pass `archived=True`). A live workspace is never refused."""
        return (archived or retired) and not self.allows(platform, workspace_id)

    def refuses_row(self, platform: str, workspace_id: str, row: TenantRow | None) -> bool:
        """`refuses` for what the database says: no row, an archived row or a retired one."""
        return self.refuses(
            platform,
            workspace_id,
            archived=row is None or row.archived_at is not None,
            retired=row is not None and row.retired_at is not None,
        )

    def require(self, platform: str, workspace_id: str) -> None:
        if not self.allows(platform, workspace_id):
            raise WorkspaceNotAllowed(platform=platform, workspace_id=workspace_id)

    def _list(self, platform: str) -> frozenset[str] | None:
        if platform == "discord":
            return self.discord
        if platform == "slack":
            return self.slack
        if platform == "teams":
            return self.teams
        return None  # cli and other platforms have no list
