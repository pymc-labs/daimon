"""What a room outside people read, or an asker who is not internal, takes from a session.

One rule for every path that starts or continues a session (`outside_access`). Its inputs
are the room's audience (`daimon.core.channel_audience.ChannelAudience`, None for a turn
with no room) and the standing, now, of the person the turn is for: the asker, a routine's
or watch's owner, or a bot's own account. It returns two answers:

- the signed-identity servers leave a contained room in mode `on`
  (`daimon.core.relay_scope.without_identity_relays`);
- GitHub: keep, withhold, or unknown. A contained room and an asker who is confirmed not
  internal withhold it. A room whose facts are unknown, or a person whose standing nobody
  can read, is unknown: never read as a confirmed role loss.

The GitHub answer is judged on the stored room facts in mode `on` and on the facts a
`shadow` read carries, so Report only sees what `on` would do. `off` keeps GitHub.
Pure: no I/O.
"""

from __future__ import annotations

import uuid
from dataclasses import dataclass
from typing import Final, Literal

from daimon.core.channel_audience import AudienceMode, ChannelAudience, Standing, log_shadow

GithubAnswer = Literal["keep", "withhold", "unknown"]
GithubReason = Literal[
    "contained", "not_internal", "room_unknown", "standing_unknown", "room_agent", "forced"
]


@dataclass(frozen=True)
class GithubAccess:
    """The rule's GitHub answer for one turn, and the mode it was decided in.

    `mode` is the server's `audience_hold` mode: only `on` applies the answer.
    """

    answer: GithubAnswer
    reason: GithubReason | None
    mode: AudienceMode

    @property
    def withheld(self) -> bool:
        """The rule takes GitHub away (whether or not the mode applies it)."""
        return self.answer == "withhold"

    @property
    def without_github(self) -> bool:
        """A session built now gets no GitHub access: mode `on`, and the answer is not
        "keep". An unknown answer starts a new session without it too; an existing session
        that holds it waits (`daimon.core.session_preparation`)."""
        return self.mode == "on" and self.answer != "keep"


def github_tightened(before: GithubAccess, now: GithubAccess) -> bool:
    """The rule took GitHub away between `before`, which a session was built or prepared
    with, and `now`: that session must not take the turn. Every late check uses this."""
    return now.without_github and not before.without_github


#: The answer where the rule does not apply: no Discord room rule, or mode `off`.
KEEP_GITHUB: Final = GithubAccess("keep", None, "off")


@dataclass(frozen=True)
class OutsideAccess:
    """Both answers of `outside_access` for one turn."""

    identity_servers_out: bool
    github: GithubAccess


#: What a room reports when a mode reads facts and has none: contained, unknown.
_UNKNOWN_ROOM: Final = ChannelAudience(contained=True, known=False, narrow=True, source="facts")


#: A session the person started over without repos (`daimon.core.github_fresh_start`).
FORCED_WITHOUT_GITHUB: Final = GithubAccess("withhold", "forced", "on")


def room_facts(mode: AudienceMode, audience: ChannelAudience | None) -> ChannelAudience | None:
    """The stored facts the rule reads for a room, None for a turn with no room.

    Mode `on` reads the facts the audience came from; `shadow` the facts it carries
    beside the registry answer. A facts read that failed is an unknown room.
    """
    if audience is None or mode == "off":
        return None
    if mode == "on":
        return audience if audience.source == "facts" else _UNKNOWN_ROOM
    return audience.shadow or _UNKNOWN_ROOM


def outside_access(
    *,
    mode: AudienceMode,
    audience: ChannelAudience | None,
    standing: Standing | None,
    room_agent: bool = False,
) -> OutsideAccess:
    """What the turn's room and person take from its session.

    `audience` is None for a turn with no room (a DM, agent chat, web chat). `standing` is
    None where nobody is asking (no person to judge, e.g. a shared thread's own session);
    it is then not a reason. An admin or owner is judged like anyone else, and nothing
    overrides a contained room, except the agent an operator approved for it
    (`room_agent`, `daimon.core.repo_agent_rooms`), which keeps GitHub there.
    """
    identity_servers_out = (
        mode == "on" and audience is not None and audience.source == "facts" and audience.contained
    )
    return OutsideAccess(
        identity_servers_out=identity_servers_out,
        github=github_access(
            mode=mode,
            room=room_facts(mode, audience),
            standing=standing,
            room_agent=room_agent and audience is not None,
        ),
    )


def github_access(
    *,
    mode: AudienceMode,
    room: ChannelAudience | None,
    standing: Standing | None,
    room_agent: bool = False,
) -> GithubAccess:
    """The GitHub answer from the room's facts (`room_facts`) and the person's standing.

    In order: the room's approved agent (`room_agent`) keeps GitHub, whatever the facts or
    the person; then a known contained room withholds; then a team room keeps it; then a
    room nobody can yet say anything about is unknown, for everyone, since it may be a team
    room; only then does the person's standing count. A known contained room withholds even
    when the person's standing is unknown. In a team room (an admin counts everyone there
    as team) everyone keeps GitHub, people with no internal role included.
    """
    if mode == "off":
        return KEEP_GITHUB
    if room_agent:
        return GithubAccess("keep", "room_agent", mode)
    if room is not None and room.contained and room.known:
        return GithubAccess("withhold", "contained", mode)
    if room is not None and room.known and room.team_by_mark:
        return GithubAccess("keep", None, mode)
    if room is not None and room.contained:
        return GithubAccess("unknown", "room_unknown", mode)
    if standing == "not_internal":
        return GithubAccess("withhold", "not_internal", mode)
    if standing == "unknown":
        return GithubAccess("unknown", "standing_unknown", mode)
    return GithubAccess("keep", None, mode)


def log_github_answer(
    access: GithubAccess,
    *,
    tenant_id: uuid.UUID,
    channel_id: str | None,
    agent: str | None,
) -> None:
    """One line for a session that keeps GitHub where the rule would take it away, and
    for one the room's approved agent keeps it in (`room_agent`).

    Written in mode `on` and in Report only alike. Ids and a reason; no person.
    """
    if access.reason is None:
        return
    log_shadow(
        "github_room_agent"
        if access.answer == "keep"
        else "github_withheld"
        if access.withheld
        else "github_unknown",
        tenant_id=tenant_id,
        channel_id=channel_id,
        agent=agent,
        reason=access.reason,
    )


RoomReaders = Literal["outside", "outside_counted_as_team"]


def room_cue(mode: AudienceMode, audience: ChannelAudience | None) -> RoomReaders | None:
    """Who besides the team can read the room, for the agent's turn controls.

    `outside`: people with no internal role can read it. `outside_counted_as_team`: they
    can, and an admin counts them as team there. None in modes `off` and `shadow`, for a
    turn with no room, and while the room's facts are unknown. Never a name or a count.
    """
    if mode != "on" or audience is None or audience.source != "facts" or not audience.known:
        return None
    if audience.contained:
        return "outside"
    if audience.team_by_mark:
        return "outside_counted_as_team"
    return None


__all__ = [
    "KEEP_GITHUB",
    "GithubAccess",
    "GithubAnswer",
    "GithubReason",
    "OutsideAccess",
    "RoomReaders",
    "Standing",
    "github_access",
    "log_github_answer",
    "outside_access",
    "room_cue",
    "room_facts",
]
