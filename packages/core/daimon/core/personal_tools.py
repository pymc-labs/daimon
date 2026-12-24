from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import Final, cast

from anthropic.types.beta import BetaManagedAgentsAgent
from daimon.core.agent_pins import agent_pin_names
from daimon.core.config import DoorServer
from daimon.core.door_registration import DoorRegistration
from daimon.core.ma_metadata_keys import MA_METADATA_KEY_TENANT
from daimon.core.permissions import hub_sees
from daimon.core.place_decision import Operation, PlaceCalculation, restriction_for
from daimon.core.tool_safety import ToolSafetyPolicy, operator_denied_key
from sqlalchemy.ext.asyncio import AsyncSession

#: What an agent in a signed-in person's coding-tool conversation prepares a change to company data
#: with, and edits an opened file with. It reads through the data server's connection.
COMPANY_DATA_TOOLS: Final = frozenset(
    {
        "prepare_company_data_change",
        "prepare_file_access",
        "edit_open_file",
    }
)


@dataclass(frozen=True, slots=True)
class PersonalTools:
    agents: tuple[str, ...]
    denied: frozenset[str]
    asks: frozenset[str]
    operator_writes: frozenset[str]


class PersonalToolsUnreadable(Exception): ...


def _valid_name(value: object) -> bool:
    return isinstance(value, str) and bool(value) and value == value.strip()


def _valid_metadata(value: object, tenant: str) -> bool:
    if not isinstance(value, Mapping):
        return False
    metadata = cast("Mapping[object, object]", value)
    return metadata.get(MA_METADATA_KEY_TENANT) == tenant and all(
        isinstance(key, str) and isinstance(entry, str) for key, entry in metadata.items()
    )


async def personal_tools_in(
    session: AsyncSession,
    *,
    calculation: PlaceCalculation,
    agents: Sequence[BetaManagedAgentsAgent],
    declaration: DoorServer,
    registration: DoorRegistration,
    responder: str | None,
    is_admin: bool,
    safety: ToolSafetyPolicy,
    tool: str | None,
    arguments: Mapping[str, object] | None,
    callers: frozenset[str] | None = None,
) -> PersonalTools | None:
    """The person's rules for the tools, for the declared agents or only for `callers`; None
    where they may use none of those agents."""
    tenant = str(calculation.place.tenant_id)
    evidence: dict[str, tuple[BetaManagedAgentsAgent, tuple[str | None, ...]]] = {}
    for agent in agents:
        if (
            not {"id", "name", "version", "metadata"} <= agent.model_fields_set
            or not _valid_name(agent.id)
            or not _valid_name(agent.name)
            or type(agent.version) is not int
            or not _valid_metadata(agent.metadata, tenant)
            or agent.archived_at is not None
        ):
            raise PersonalToolsUnreadable
        names = agent_pin_names(agent.name, agent.metadata)
        if any(name is not None and not _valid_name(name) for name in names):
            raise PersonalToolsUnreadable
        if agent.id in evidence:
            previous, _ = evidence[agent.id]
            if (previous.name, previous.version, previous.metadata) != (
                agent.name,
                agent.version,
                agent.metadata,
            ):
                raise PersonalToolsUnreadable
        else:
            evidence[agent.id] = (agent, names)

    qualifying = tuple(
        sorted(
            agent_id
            for agent_id, (agent, names) in evidence.items()
            if (agent.name in declaration.agents if callers is None else agent_id in callers)
            and hub_sees(calculation.rules, is_admin=is_admin, names=names, responder=responder)
        )
    )
    if not qualifying and callers != frozenset():
        return None

    server = registration.name
    candidates = {name for name, _ in declaration.door.tools}
    if tool is not None:
        candidates.add(tool)
    denied: set[str] = set()
    asks: set[str] = set()
    for agent_id in qualifying or ("",):
        restrictions = await calculation.restrictions_in(
            session,
            Operation(
                agent=agent_id,
                server=registration.name,
                server_url=registration.local_url,
                tool=tool,
                listing=tool is None,
            ),
        )
        wildcard = restriction_for(restrictions, f"{server}/*")
        for name in candidates:
            for rule in (restriction_for(restrictions, f"{server}/{name}"), wildcard):
                if rule is not None:
                    if rule.rule == "deny":
                        denied.add(name)
                    if rule.rule == "ask":
                        asks.add(name)

    operator_writes: set[str] = set()
    for name in candidates:
        if (
            operator_denied_key(
                safety,
                server_name=server,
                tool_name=name,
                arguments=arguments if name == tool else None,
                own=False,
            )
            is not None
        ):
            denied.add(name)
        if safety.effects.get(f"{server}/{name}", safety.effects.get(server)) == "write":
            operator_writes.add(name)

    return PersonalTools(qualifying, frozenset(denied), frozenset(asks), frozenset(operator_writes))
