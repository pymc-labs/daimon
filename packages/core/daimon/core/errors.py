"""Pure error taxonomy for daimon-core. No I/O, no state, stdlib-only.

Adapters catch `DaimonError | anthropic.APIError` at their edge. The SDK's
`APIError` hierarchy (`APIStatusError` with `.status_code` / `.type`,
`APIConnectionError` for network failures) is already a good taxonomy — we
don't re-wrap it. The one conversion boundary is the turn driver, which maps
`anthropic.APIError` to `TurnError(kind="upstream")` so the state machine has
a renderable block; the SDK exception is preserved as `__cause__`. The one
exception to that boundary is `"ceiling"` (`daimon.core.turn.ceiling`): a
core-raised kind with no upstream cause, produced when the per-turn
wall-clock ceiling fires rather than by converting an MA response.
"""

from __future__ import annotations

from typing import Literal

TurnKind = Literal[
    "interrupted",
    "interrupt_timeout",
    "connection_lost",
    "upstream",
    "refused",
    "reducer_bug",
    "requires_action",
    "ceiling",
]


class DaimonError(Exception):
    """Base class for all daimon-raised errors. Adapters catch this at the edge."""


class UserFacingError(DaimonError):
    """Audited, authored guidance safe to show without exception diagnostics.

    Raise with deliberate copy, never provider bodies, credentials, internal
    identifiers or another exception's text. Unmarked errors stay private.
    """


class AgentArchiveChanged(UserFacingError):
    def __init__(self) -> None:
        super().__init__("The agent changed. Find it by its current name and try again.")


class AgentNeededBySpace(UserFacingError):
    """Archiving or retiring the agent would take away a Space's answer."""


class WatchFeatureUnreadable(DaimonError):
    """A watch's `watches` feature could not be read; retry later, never treat it as Off."""


class AgentNameCollision(DaimonError):
    """An agent already uses the requested name in this workspace."""


class AgentNameReserved(UserFacingError):
    """The name is `<agent>-reader` for an existing agent (`reader_agent.refuse_reader_name`)."""

    def __init__(self, name: str) -> None:
        super().__init__(
            f"The name {name} is kept for the copy of an agent that answers its "
            "published reports. Pick another name."
        )
        self.name = name


class ConfigError(DaimonError):
    """Bad env vars or missing required keys at command start."""


class SpecError(DaimonError):
    """Failure to read, parse, or validate a spec file (defaults/ or user-authored)."""


class DefaultsError(DaimonError):
    """YAML-authoring or skill-packaging validation failure during
    `apply_defaults`. Raised before any MA or DB write when the `defaults/`
    tree is internally inconsistent.
    """


class SkillsListTruncatedError(DefaultsError):
    """Raised when ``skills.list`` returns a full page of results.

    MA never populates ``next_page`` for skills at any page boundary (verified
    live, 2026-06-10), so a full page means the org skill view is truncated.
    Any create/delete decision made on
    a truncated view is unsafe — callers in write contexts must treat this as a
    hard failure rather than silently proceeding.
    """


class StoreError(DaimonError):
    """DB constraint violation, expected row missing, uniqueness violation."""


class SettlePending(StoreError):
    """A tenant still has usage waiting to settle; retiring it now leaves that unbilled."""


class RoutineAlreadyRunning(StoreError):
    """An enabled routine cannot be resumed and rescheduled again."""


class RoutineMoved(StoreError):
    """The routine runs as a workflow now; it changes there, or after it converts back."""

    def __init__(self) -> None:
        super().__init__("This routine moved to Workflows. Change it there.")


class TurnError(DaimonError):
    """A renderable turn failure. Carried on `TurnState.error`."""

    def __init__(
        self,
        *,
        kind: TurnKind,
        message: str = "",
        cause: object | None = None,
    ) -> None:
        super().__init__(message)
        self.kind: TurnKind = kind
        self.message: str = message
        self.cause: object | None = cause

    def __str__(self) -> str:
        # Surface kind in tracebacks/logs; default Exception.__str__ returns
        # only self.args[0] (the message), which can be empty.
        if self.message:
            return f"{self.kind}: {self.message}"
        return self.kind


class BootstrapError(DaimonError):
    """Startup / factory validation failure: required setting missing, secret
    too short, refusing to mint a daimon-mcp credential for the system account.
    Raised from `create_mcp_app` factory and `ensure_mcp_vault` guard rails.
    """


class SlackOAuthError(DaimonError):
    """Raised when Slack oauth.v2.access returns an ok:false payload."""


class SessionRetired(UserFacingError):
    """History remains readable, but this session can no longer be mutated.

    Every raise carries a sentence written for the person in the thread.
    """


class StaleChannelValue(DaimonError):
    """A channel setting changed since the caller read it; nothing was written.

    `setting` names it and `current` is its value now, as JSON.
    """

    def __init__(self, setting: str, current: object) -> None:
        super().__init__("This changed since you opened it. Reload and try again.")
        self.setting = setting
        self.current = current
