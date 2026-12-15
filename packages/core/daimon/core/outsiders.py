"""Visibility facts supplied by adapters, separate from channel reading rules."""

from pydantic import BaseModel, ConfigDict

OUTSIDERS_WARNING = (
    "⚠ People outside your organisation can view this channel. It is not confidential."
)
INTERNAL_ROLES_HINT = "Name your internal roles to check this"
OUTSIDER_CHECK_SKIPPED = "Outsider check skipped; outside access could not be checked."


def team_channel_note(count: int | None) -> str:
    """What a channel marked as a team channel says in place of the outsider warning."""
    who = (
        "People here without an internal role"
        if count is None
        else "1 person here has no internal role and"
        if count == 1
        else f"{count} people here have no internal role and"
    )
    verb = "counts" if count == 1 else "count"
    return f"{who} {verb} as your team in this channel. An admin set that."


class OutsiderVisibility(BaseModel):
    model_config = ConfigDict(frozen=True)

    outsiders_can_view: bool | None = None
    note: str | None = None
    #: People with no internal role can view the channel and an admin's mark makes them
    #: team there: `note` says so, and `outsiders_can_view` is False.
    team_channel: bool = False

    def lines(self, *, readers: str) -> tuple[str, ...]:
        if readers == "own":
            return ()
        return (
            *((OUTSIDERS_WARNING,) if self.outsiders_can_view else ()),
            *((self.note,) if self.note else ()),
        )
