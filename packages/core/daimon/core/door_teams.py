"""Which team's connection a private change uses, settled before its approval card appears.

Only the data server knows which of a person's teams hold a connection. The agent asks it with
the read `connected_teams`; Daimon keeps the answer (`stores.door_offers`) and shows a card only
for a change that names one of those teams. The card then says the team, and the approval covers
it, because it is one of the change's own arguments. Daimon never adds or changes an argument.

A receiver takes part by declaring that read. One that does not is left alone.
"""

from __future__ import annotations

import json
from collections.abc import Collection, Mapping
from dataclasses import dataclass
from typing import Any, Final, cast
from uuid import UUID

from daimon.core.config import DoorServer
from daimon.core.stores.door_offers import OfferKey

CONNECTED_TEAMS: Final = "connected_teams"
_TEAM: Final = "team"
_MAX_TEAMS: Final = 200
_MAX_NAME: Final = 200


@dataclass(frozen=True, slots=True)
class ConnectedTeams:
    """The person's teams that can use one tool. `connection` is the service's own name."""

    tool: str
    connection: str
    teams: tuple[str, ...]


def _name(value: object) -> bool:
    return type(value) is str and 0 < len(value) <= _MAX_NAME and value == value.strip()


def read_teams(value: object, *, tool: object) -> ConnectedTeams | None:
    """The structured answer to a question about `tool`, or None when it is not exactly that."""
    if not isinstance(value, Mapping):
        return None
    answer = cast("Mapping[object, object]", value)
    teams, connection = answer.get("teams"), answer.get("connection")
    if (
        not _name(tool)
        or answer.get("tool") != tool
        or not _name(connection)
        or not isinstance(teams, list)
        or len(names := cast("list[object]", teams)) > _MAX_TEAMS
        or not all(_name(name) for name in names)
        or len(set(names)) != len(names)
    ):
        return None
    return ConnectedTeams(str(tool), str(connection), tuple(str(name) for name in names))


def teams_facts(found: ConnectedTeams) -> dict[str, Any]:
    return {"tool": found.tool, "connection": found.connection, "teams": list(found.teams)}


def teams_key(
    *,
    tenant_id: UUID,
    account_id: UUID,
    conversation: str,
    agent_id: UUID,
    server: str,
    tool: str,
) -> OfferKey:
    return OfferKey(tenant_id, account_id, conversation, agent_id, server, "teams", tool)


def asks_for_team(server: DoorServer, tool: str) -> bool:
    """Whether a private change by `tool` must name its team before its card."""
    card = server.door.cards.get(tool)
    return (
        card is not None
        and any(path == _TEAM for path, _ in card.fields)
        and dict(server.door.tools).get(CONNECTED_TEAMS) == "read"
    )


def named_team(ordered_arguments: str) -> object:
    return cast("dict[str, object]", json.loads(ordered_arguments)).get(_TEAM)


def _listed(names: Collection[str]) -> str:
    *most, last = names
    return f"{', '.join(most)} and {last}" if most else last


def team_refusal(found: ConnectedTeams | None, *, tool: str, team: object) -> str | None:
    """Why this change gets no card yet, for the agent; None when it names a connected team."""
    if found is None:
        return (
            f'Nothing changed yet. Call {CONNECTED_TEAMS} with tool "{tool}" first, then call '
            "this again with team set to one of the names it gives."
        )
    name = found.connection
    if not found.teams:
        return (
            f"Nothing changed. {name} isn't connected for any of this person's teams. "
            "They can ask an admin to connect it."
        )
    if type(team) is str and team in found.teams:
        return None
    teams = _listed(found.teams)
    if team is not None:
        return (
            f"Nothing changed. {name} isn't connected for the team this names. It is connected "
            f"for {teams}. Ask the person which to use, then call this again with team set to "
            "exactly that name."
        )
    if len(found.teams) == 1:
        return (
            f"Nothing changed yet. {name} is connected for {teams}. Call this again with team "
            f'"{teams}".'
        )
    return (
        f"Nothing changed yet. {name} is connected for {teams}. Unless the person already said "
        "which, ask them. Then call this again with team set to exactly that name."
    )


TEAM_LEFT: Final = (
    "Nothing changed. This person is no longer in that team, or it no longer uses this "
    f"connection. Call {CONNECTED_TEAMS} again to see which teams they can use."
)
#: The same on the person's own card.
TEAM_LEFT_NOTICE: Final = (
    "Nothing changed. You’re no longer in that team, or it no longer uses this connection."
)
