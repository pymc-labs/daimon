"""Read saved permissions and compare their answers before and after a server swap."""

from __future__ import annotations

import uuid
from collections import Counter, defaultdict
from collections.abc import AsyncIterable, Callable, Iterable, Mapping, Sequence
from dataclasses import dataclass
from functools import reduce
from itertools import combinations

from anthropic.types.beta import BetaManagedAgentsAgent
from daimon.core.authz import Subject
from daimon.core.channel_changes import ChannelChangeRefused
from daimon.core.channel_settings import tool_server_url
from daimon.core.ma_metadata_keys import MA_METADATA_KEY_TENANT
from daimon.core.mcp_attach import build_attached_spec, replaced_server_url
from daimon.core.mcp_server_url import canonical_mcp_url, same_mcp_url
from daimon.core.own_tools import REPLACED_BY, candidate_old_names, replacement_call_inputs
from daimon.core.space_access import (
    NoRoom,
    Place,
    Room,
    Spaces,
    Standing,
    current_tool_key,
    load_spaces,
    resolve_server_matches,
    server_matches,
)
from daimon.core.spaces import WORKSPACE
from daimon.core.stores.agent_tool_rules import (
    AgentToolRule,
    StoredAgentToolRule,
    call_matches,
    get_rule,
    get_space_rule,
    list_stored_rules,
    resolve_call,
    rule_writer_space,
    validate_rule_edit,
)
from daimon.core.stores.spaces import RuleRow
from daimon.core.tool_safety import (
    DAIMON_SERVER_NAME,
    ResolvedAgentToolRule,
    ToolCall,
    ToolVerdict,
    daimon_endpoint,
    stricter_agent_tool_rule,
)
from daimon.core.turn.approvals import RuleRead, resolve_bound_rule
from pydantic import ValidationError
from sqlalchemy import Text, cast, func, select
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession

from .names import Name, Table


class IncompleteSwapRead(RuntimeError):
    """The workspace inventory cannot be used to calculate a swap."""


@dataclass(frozen=True)
class AgentSnapshot:
    id: str
    name: str
    revision: int
    source_names: tuple[str, ...]
    destination_names: tuple[str, ...]


@dataclass(frozen=True)
class UnmappedRule:
    source: StoredAgentToolRule
    requested_tool: str | None
    guidance: str


@dataclass(frozen=True)
class WriteTarget:
    agent_id: str
    agent_name: str
    space_id: uuid.UUID | None
    channel_id: str | None
    tool_key: str
    server_url: str
    rule: ResolvedAgentToolRule


@dataclass(frozen=True)
class Case:
    agent_id: str
    room: str | None
    place: Place | None
    key: str
    arguments: tuple[tuple[str, str | bool], ...] = ()

    @property
    def call(self) -> ToolCall:
        server, _, tool = self.key.partition("/")
        return ToolCall(
            tool_use_id="swap", server_name=server, tool_name=tool, input=dict(self.arguments)
        )


@dataclass(frozen=True)
class Answer:
    address: str | None
    rule: ResolvedAgentToolRule | None
    matches: tuple[StoredAgentToolRule, ...] = ()


@dataclass(frozen=True)
class CaseEvidence:
    case: Case
    sources: tuple[tuple[Case, Answer], ...]
    destination: Answer
    required: ResolvedAgentToolRule
    projected: Answer


@dataclass(frozen=True)
class RuleMove:
    tool_key: str
    sources: tuple[StoredAgentToolRule, ...]
    existing: tuple[AgentToolRule, ...]
    rule: ResolvedAgentToolRule
    already_at_destination: bool
    target: WriteTarget | None
    cases: tuple[CaseEvidence, ...]
    reason: str | None = None


@dataclass(frozen=True)
class AttachmentCollision:
    agent_id: str
    server_name: str
    existing_url: str | None
    requested_url: str
    reason: str


@dataclass(frozen=True)
class SwapReport:
    tenant_id: uuid.UUID
    source_url: str
    destination_url: str
    agents: tuple[AgentSnapshot, ...]
    saved_rules: tuple[StoredAgentToolRule, ...]
    moves: tuple[RuleMove, ...]
    occupied: tuple[RuleMove, ...]
    unmapped: tuple[UnmappedRule, ...]
    cleared: tuple[StoredAgentToolRule, ...]
    inactive: tuple[StoredAgentToolRule, ...]
    attachment_collisions: tuple[AttachmentCollision, ...]


@dataclass(frozen=True)
class Runtime:
    public_url: str | None
    verdict: Callable[[Case, ResolvedAgentToolRule | None, bool], ToolVerdict] | None = None


type Bindings = dict[str, dict[str, str]]
type RowIdentity = tuple[uuid.UUID, str, str | None, str, int]
type Observations = dict[Case, Answer]
type SourceAnswers = dict[Case, list[tuple[Case, Answer]]]


def _identity(row: AgentToolRule) -> RowIdentity:
    return row.tenant_id, row.agent_id, row.channel_id, row.tool_key, row.revision


def _bindings(
    agents: Sequence[BetaManagedAgentsAgent],
    source: str,
    name: str,
    destination: str,
    also: Mapping[str, str],
) -> tuple[Bindings, Bindings, dict[str, AttachmentCollision]]:
    before: Bindings = {}
    after: Bindings = {}
    collisions: dict[str, AttachmentCollision] = {}
    for agent in agents:
        urls = {
            entry.name: tool_server_url(agent, f"{entry.name}/*") for entry in agent.mcp_servers
        }
        if len(urls) != len(agent.mcp_servers):
            raise IncompleteSwapRead("An agent returned the same server name twice.")
        before[agent.id] = after[agent.id] = urls
        if not any(same_mcp_url(url, source) for url in (urls | dict(also)).values()):
            continue
        if (held := replaced_server_url(agent, server_name=name, url=destination)) is not None:
            collisions[agent.id] = AttachmentCollision(
                agent.id, name, held, destination, "The attachment name already points elsewhere."
            )
        elif name not in urls:
            servers, _ = build_attached_spec(agent, server_name=name, url=destination)
            after[agent.id] = {entry["name"]: entry["url"] for entry in servers}
    return before, after, collisions


def _calls(
    tenant: uuid.UUID,
    rows: Sequence[StoredAgentToolRule],
    spaces: Spaces,
    before: Bindings,
    after: Bindings,
    also: Mapping[str, str],
    successors: Iterable[str],
) -> Iterable[Case]:
    rooms = {r.channel_id for r in rows if r.channel_id is not None} | spaces.pinned.keys()
    other = "unmentioned-room"
    while other in rooms:
        other += "-"
    names = (WORKSPACE, *sorted(spaces.named))
    standings = dict.fromkeys(((), *((name,) for name in names), *combinations(names, 2), names))
    tools = (
        {r.tool_key.partition("/")[2] for r in rows}
        | {current_tool_key(r.tool_key).partition("/")[2] for r in rows}
        | set(successors)
    )
    saved_names = {r.tool_key.partition("/")[0] for r in rows}
    variants: dict[str, list[tuple[tuple[str, str | bool], ...]]] = {}
    for new, old in REPLACED_BY.items():
        if new not in tools and old.isdisjoint(tools):
            continue
        choices = {
            candidate_old_names(new, args): tuple(args.items())
            for args in reversed(replacement_call_inputs(new))
        }
        variants[new] = list(choices.values())

    for agent in before:
        for room in (None, *sorted(rooms), other):
            room_fact = Room(room) if room is not None else NoRoom("a call without a room")
            places = (
                None,
                Place(tenant, "web", room_fact, None, outside_room=True, known=True),
                *(
                    Place(tenant, "web", room_fact, None, standing=Standing(s), known=True)
                    for s in standings
                    if s
                ),
            )
            for place in places:
                for server in sorted(
                    before[agent].keys() | after[agent].keys() | also.keys() | saved_names
                ):
                    for tool in sorted(
                        tools | (variants.keys() if server == DAIMON_SERVER_NAME else set())
                    ):
                        for args in (
                            variants.get(tool, [()]) if server == DAIMON_SERVER_NAME else [()]
                        ):
                            yield Case(agent, room, place, f"{server}/{tool}", args)


async def _observe(
    rows: Sequence[StoredAgentToolRule],
    spaces: Spaces,
    bindings: Bindings,
    also: Mapping[str, str],
    cases: Iterable[Case],
) -> Observations:
    placed = [
        (RuleRow(r.space_id, r.tool_key, r.server_url, r.channel_id, r.rule, r.scope), r)
        for r in rows
    ]
    linked = {id(rule): saved for rule, saved in placed}
    by_agent = {
        agent: tuple(
            rule for rule, row in placed if row.space_id is not None or row.agent_id == agent
        )
        for agent in bindings
    }
    space_reads: dict[
        tuple[str, Place, str],
        tuple[dict[str, ResolvedAgentToolRule], dict[str, list[StoredAgentToolRule]]],
    ] = {}
    own_rows = {agent: [r for r in rows if r.agent_id == agent] for agent in bindings}
    found: Observations = {}
    for case in cases:
        server, _, tool = case.key.partition("/")
        urls = bindings[case.agent_id]
        address = also.get(server, urls.get(server))
        if case.place is not None:
            if address is None:
                found[case] = Answer(None, None)
                continue
            key = (case.agent_id, case.place, address)
            if key not in space_reads:
                matches = tuple(
                    server_matches(
                        case.place, spaces, rules=by_agent[case.agent_id], server_url=address
                    )
                )
                evidence: dict[str, list[StoredAgentToolRule]] = defaultdict(list)
                for name, row in matches:
                    evidence[name].append(linked[id(row)])
                space_reads[key] = resolve_server_matches(matches), evidence
            rules, evidence = space_reads[key]
            found[case] = Answer(address, rules.get(tool), tuple(evidence.get(tool, ())))
        else:
            agent = case.agent_id

            async def read(
                key: str,
                url: str,
                room: str | None,
                saved: Sequence[StoredAgentToolRule] = own_rows[agent],
            ) -> RuleRead[StoredAgentToolRule]:
                if not saved:
                    return None, ()
                matched = call_matches(
                    saved,
                    tenant_id=saved[0].tenant_id,
                    agent_id=saved[0].agent_id,
                    tool_key=key,
                    server_url=url,
                    channel_id=room,
                )
                return resolve_call(matched), matched

            rule, saved = await resolve_bound_rule(
                case.call, read, server_urls=urls, channel_id=case.room, also_urls=also
            )
            found[case] = Answer(address, rule, saved)
    return found


def _successor(row: StoredAgentToolRule, names: Table) -> Name:
    current = current_tool_key(row.tool_key).partition("/")[2]
    renamed = names.renamed(current)
    if renamed.new == current:
        return names.renamed(row.tool_key.partition("/")[2])
    return renamed


def _mapped_answers(
    before: Observations,
    after: Observations,
    successors: Mapping[RowIdentity, str],
    source: str,
    destination: str,
    name: str,
) -> SourceAnswers:
    destinations: dict[tuple[str, str | None, Place | None, str], list[Case]] = defaultdict(list)
    for case, answer in after.items():
        if (
            answer.address is not None
            and same_mcp_url(answer.address, destination)
            and (case.place is not None or case.call.server_name == name)
        ):
            destinations[case.agent_id, case.room, case.place, case.call.tool_name].append(case)
    found: SourceAnswers = defaultdict(list)
    for case, answer in before.items():
        if (
            answer.rule is None
            or answer.address is None
            or not same_mcp_url(answer.address, source)
            or current_tool_key(case.key) != case.key
        ):
            continue
        for successor in sorted(
            {successors[_identity(r)] for r in answer.matches if _identity(r) in successors}
        ):
            for target in destinations[case.agent_id, case.room, case.place, successor]:
                found[target].append((case, answer))
    return found


async def _preflight(
    session: AsyncSession,
    tenant: uuid.UUID,
    target: WriteTarget,
) -> tuple[tuple[AgentToolRule, ...], str | None]:
    key, channel = target.tool_key, target.channel_id
    agent = await get_rule(
        session, tenant_id=tenant, agent_id=target.agent_id, tool_key=key, channel_id=channel
    )
    space = (
        await get_space_rule(
            session, tenant_id=tenant, space_id=target.space_id, tool_key=key, channel_id=channel
        )
        if target.space_id is not None
        else None
    )
    existing = tuple(row for row in (agent, space) if row is not None)
    if existing:
        return existing, "A saved rule already occupies the destination key."
    if (
        await rule_writer_space(session, tenant_id=tenant, agent_id=target.agent_id)
        != target.space_id
    ):
        return (), "The original rule owner no longer writes to that placement."
    try:
        await validate_rule_edit(
            session,
            tenant_id=tenant,
            agent_name=target.agent_name,
            server_url=target.server_url,
            rule=target.rule.rule,
            scope=target.rule.scope,
            actor=Subject(is_admin=True),
            tool_key=key,
            channel_id=channel,
        )
    except (PermissionError, ValueError) as exc:
        return (), str(exc)
    return (), None


@dataclass(frozen=True)
class Proposal:
    target: WriteTarget
    sources: tuple[StoredAgentToolRule, ...]
    relevant: tuple[Case, ...]
    existing: tuple[StoredAgentToolRule, ...]
    already: bool
    reason: str | None


def _project(
    rows: Sequence[StoredAgentToolRule], pending: Iterable[Proposal]
) -> tuple[StoredAgentToolRule, ...]:
    return (
        *rows,
        *(
            p.sources[0].model_copy(
                update={
                    "agent_id": p.target.agent_id,
                    "agent_name": p.target.agent_name,
                    "channel_id": p.target.channel_id,
                    "space_id": p.target.space_id,
                    "tool_key": p.target.tool_key,
                    "server_url": p.target.server_url,
                    "rule": p.target.rule.rule,
                    "scope": p.target.rule.scope,
                    "revision": 1,
                }
            )
            for p in pending
        ),
    )


def _changes_default(case: Case, before: Answer, after: Answer, runtime: Runtime | None) -> bool:
    if (
        before.address is None
        or before.rule is not None
        or after.rule is None
        or after.rule.rule != "allow"
    ):
        return False
    return (
        runtime is None
        or runtime.verdict is None
        or any(
            runtime.verdict(case, None, attended).outcome != "allow"
            and runtime.verdict(case, after.rule, attended).outcome == "allow"
            for attended in (True, False)
        )
    )


async def _compare(
    rows: Sequence[StoredAgentToolRule],
    spaces: Spaces,
    current: Bindings,
    proposed: Bindings,
    also: Mapping[str, str],
    before: Observations,
    proposals: Sequence[Proposal],
    required: Mapping[Case, ResolvedAgentToolRule],
    runtime: Runtime | None,
) -> tuple[Observations, dict[WriteTarget, str], dict[str, Case]]:
    pending = {p.target: p for p in proposals if p.reason is None and not p.already}
    rejected: dict[WriteTarget, str] = {}
    attachments: dict[str, Case] = {}
    while True:
        bindings = {a: (current[a] if a in attachments else urls) for a, urls in proposed.items()}
        projected_rows = _project(rows, pending.values())
        after = await _observe(projected_rows, spaces, bindings, also, before)
        removed: dict[WriteTarget, str] = {}
        for case, destination in before.items():
            answer = after[case]
            related = {t for t, p in pending.items() if case in p.relevant}
            needs = required.get(case)
            if _changes_default(case, destination, answer, runtime):
                reason = "The call's default permission cannot be preserved with this allowance."
            elif answer.rule != destination.rule and (needs is None or answer.rule != needs):
                reason = "This change would alter another effective rule."
            elif related and (needs is None or answer.rule != needs):
                reason = "The complete set of edits does not preserve this call's required rule."
            else:
                continue
            if related:
                removed.update(dict.fromkeys(related, reason))

            # A write can change a call through supersession even if it supplies no match there.
            for target, row in zip(pending, projected_rows[len(rows) :], strict=True):
                if target in removed:
                    continue
                if row in answer.matches:
                    removed[target] = reason
                    continue
                remaining = (p for t, p in pending.items() if t != target)
                without = await _observe(_project(rows, remaining), spaces, bindings, also, (case,))
                if without[case].rule != answer.rule:
                    removed[target] = reason

            if bindings[case.agent_id] != current[case.agent_id]:
                original = {case.agent_id: current[case.agent_id]}
                without = await _observe(projected_rows, spaces, original, also, (case,))
                if without[case].rule != answer.rule and not related:
                    attachments[case.agent_id] = case
        if not removed and all(bindings[a] == current[a] for a in attachments):
            return after, rejected, attachments
        for target in removed:
            del pending[target]
        rejected.update(removed)


async def _report(
    session: AsyncSession,
    *,
    tenant: uuid.UUID,
    agents: Sequence[BetaManagedAgentsAgent],
    rows: tuple[StoredAgentToolRule, ...],
    spaces: Spaces,
    source: str,
    name: str,
    destination: str,
    tools: frozenset[str],
    names: Table,
    runtime: Runtime | None,
) -> SwapReport:
    also = daimon_endpoint(runtime.public_url) if runtime is not None else {}
    current, proposed, attachments = _bindings(agents, source, name, destination, also)
    source_rows = tuple(r for r in rows if same_mcp_url(r.server_url, source))
    renames = {_identity(r): _successor(r, names) for r in source_rows}
    successors = {
        key: rename.new
        for key, rename in renames.items()
        if rename.new is not None and rename.new in tools
    }
    calls = tuple(_calls(tenant, rows, spaces, current, proposed, also, successors.values()))
    before = await _observe(rows, spaces, current, also, calls)
    attached = await _observe(rows, spaces, proposed, also, calls)
    mapped = _mapped_answers(before, attached, successors, source, destination, name)
    active = {
        _identity(r)
        for case, answer in before.items()
        if current_tool_key(case.key) == case.key
        for r in answer.matches
    }
    if runtime is None:
        for row in source_rows:
            if row.tool_key.startswith(f"{DAIMON_SERVER_NAME}/"):
                possible = call_matches(
                    rows,
                    tenant_id=tenant,
                    agent_id=row.agent_id,
                    tool_key=current_tool_key(row.tool_key),
                    server_url=row.server_url,
                    channel_id=row.channel_id,
                )
                if row in possible:
                    active.add(_identity(row))
    required = {
        case: rule
        for case, sources in mapped.items()
        if (
            rule := reduce(
                stricter_agent_tool_rule, (a.rule for _, a in sources), before[case].rule
            )
        )
        is not None
    }
    by_source: dict[RowIdentity, list[Case]] = defaultdict(list)
    for case, answers in mapped.items():
        for key in dict.fromkeys(_identity(row) for _, answer in answers for row in answer.matches):
            if successors.get(key) == case.call.tool_name:
                by_source[key].append(case)
    cleared: list[StoredAgentToolRule] = []
    inactive: list[StoredAgentToolRule] = []
    unmapped: list[UnmappedRule] = []
    groups: dict[tuple[str, uuid.UUID | None, str | None, str], list[StoredAgentToolRule]] = (
        defaultdict(list)
    )
    for row in source_rows:
        key = _identity(row)
        if row.rule is None:
            cleared.append(row)
        elif key not in active:
            inactive.append(row)
        elif key not in successors:
            rename = renames[key]
            unmapped.append(UnmappedRule(row, rename.new, rename.say))
        else:
            groups[row.agent_id, row.space_id, row.channel_id, f"{name}/{successors[key]}"].append(
                row
            )

    # Both indexes omit the endpoint. A planned insert can occupy either key for another insert.
    space_keys = Counter((s, room, key) for _, s, room, key in groups if s is not None)
    agent_keys = Counter((a, room, key) for a, _, room, key in groups)
    proposals: list[Proposal] = []
    by_agent = {a.id: a.name for a in agents}
    for (agent, space, room, key), sources in groups.items():
        relevant = tuple(
            dict.fromkeys(case for row in sources for case in by_source[_identity(row)])
        )
        address = proposed.get(agent, {}).get(name, destination)
        rule = resolve_call(sources)
        assert rule is not None
        target = WriteTarget(
            agent, by_agent.get(agent, sources[0].agent_name), space, room, key, address, rule
        )
        holders, reason = await _preflight(session, tenant, target)
        if runtime is None and (
            name == DAIMON_SERVER_NAME
            or any(row.tool_key.startswith(f"{DAIMON_SERVER_NAME}/") for row in sources)
        ):
            reason = reason or "The deployment's own tool server address is needed for this rule."
        elif agent in attachments or any(c.agent_id in attachments for c in relevant):
            reason = reason or "A destination attachment would replace a different server."
        elif not relevant:
            reason = reason or "No call with this source rule reaches the proposed destination."
        elif (space is not None and space_keys[space, room, key] > 1) or agent_keys[
            agent, room, key
        ] > 1:
            reason = reason or "More than one proposed insert would occupy the destination key."
        elif rule.rule == "allow" and not any(
            answer.rule == rule
            for case in relevant
            for _, answer in mapped[case]
            if any(row in sources for row in answer.matches)
        ):
            reason = (
                reason or "The source rule does not grant this permission in any matching call."
            )

        evidence = {_identity(row) for row in holders}
        evidence.update(_identity(row) for case in relevant for row in before[case].matches)
        existing = tuple(row for row in rows if _identity(row) in evidence)
        already = bool(relevant) and all(
            before[case].address is not None and before[case].rule == required[case]
            for case in relevant
        )
        proposals.append(Proposal(target, tuple(sources), relevant, existing, already, reason))

    final, rejected, unsafe = await _compare(
        rows, spaces, current, proposed, also, before, proposals, required, runtime
    )
    for agent, case in unsafe.items():
        attachments[agent] = AttachmentCollision(
            agent,
            name,
            current[agent].get(name),
            destination,
            f"Attaching this server would change the effective rule for {case.key}.",
        )
    moves: list[RuleMove] = []
    occupied: list[RuleMove] = []
    for p in proposals:
        reason = p.reason or rejected.get(p.target)
        cases = tuple(
            CaseEvidence(case, tuple(mapped[case]), before[case], required[case], final[case])
            for case in p.relevant
        )
        needed = reduce(stricter_agent_tool_rule, (case.required for case in cases), p.target.rule)
        assert needed is not None
        target = p.target if reason is None and not p.already else None
        result = RuleMove(
            p.target.tool_key,
            p.sources,
            p.existing,
            target.rule if target is not None else needed,
            p.already,
            target,
            cases,
            reason,
        )
        (moves if reason is None else occupied).append(result)

    return SwapReport(
        tenant,
        source,
        destination,
        tuple(
            AgentSnapshot(
                a.id,
                a.name,
                a.version,
                tuple(sorted(n for n, u in current[a.id].items() if same_mcp_url(u, source))),
                tuple(sorted(n for n, u in current[a.id].items() if same_mcp_url(u, destination))),
            )
            for a in agents
        ),
        rows,
        tuple(moves),
        tuple(occupied),
        tuple(unmapped),
        tuple(cleared),
        tuple(inactive),
        tuple(attachments.values()),
    )


async def read_swap_report(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    agents: AsyncIterable[BetaManagedAgentsAgent],
    source_url: str,
    destination_name: str,
    destination_url: str,
    destination_tools: frozenset[str],
    names: Table,
    runtime: Runtime | None = None,
) -> SwapReport:
    """Compare saved rules from one snapshot against the proposed bindings and edits."""
    if (
        not canonical_mcp_url(source_url)
        or not canonical_mcp_url(destination_url)
        or same_mcp_url(source_url, destination_url)
    ):
        raise ValueError("Choose two distinct tool server addresses.")
    try:
        inventory = [agent async for agent in agents]
    except Exception as exc:
        raise IncompleteSwapRead(
            "Couldn't read the full agent list. Try the report again."
        ) from exc
    if len({a.id for a in inventory}) != len(inventory):
        raise IncompleteSwapRead("The agent list returned the same agent twice.")
    if any(
        not a.id
        or a.archived_at is not None
        or a.metadata.get(MA_METADATA_KEY_TENANT, str(tenant_id)) != str(tenant_id)
        for a in inventory
    ):
        raise IncompleteSwapRead("The agent list contains an invalid workspace identity.")

    # Callers may already own the transaction. Matching PostgreSQL snapshots bound the
    # reads without changing their isolation level or issuing a transaction-control statement.
    snapshot = select(cast(func.pg_catalog.pg_current_snapshot(), Text))
    try:
        with session.no_autoflush:
            if not session.in_transaction() and isinstance(session.bind, AsyncEngine):
                await session.connection(execution_options={"isolation_level": "REPEATABLE READ"})
            start = await session.scalar(snapshot)
            rows = tuple(await list_stored_rules(session, tenant_id=tenant_id))
            if any(row.tenant_id != tenant_id for row in rows):
                raise IncompleteSwapRead("The saved rules belong to more than one workspace.")
            report = await _report(
                session,
                tenant=tenant_id,
                agents=sorted(inventory, key=lambda a: a.id),
                rows=rows,
                spaces=await load_spaces(session, tenant_id),
                source=source_url,
                name=destination_name,
                destination=destination_url,
                tools=destination_tools,
                names=names,
                runtime=runtime,
            )
            if start is None or start != await session.scalar(snapshot):
                raise IncompleteSwapRead(
                    "Saved rules changed during the read. Try the report again."
                )
            return report
    except ChannelChangeRefused as exc:
        raise IncompleteSwapRead("An agent returned an invalid tool server binding.") from exc
    except (SQLAlchemyError, ValidationError) as exc:
        raise IncompleteSwapRead("Couldn't read the saved rules. Try the report again.") from exc
