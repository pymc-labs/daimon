"""The Agent step executor: one step turn in its lane's session, settled from the recorded result.

Flow: pick the lane (a busy one gets a lane of its own), continue its session or start one,
save the session on the attempt before the brief is sent, drive the turn through `LaneTurn`
(the scheduler's headless runner), then settle from what `complete_step`, `fail_step` or
`finish_early` recorded. A mail decision with no result fails with `no_result` after
the first turn. Other steps get one nudge after preflight passes again, then fail with
`no_result` if still empty. A question (`ask_human`) parks the step until a person answers,
as do a turn's asks to write (a rule per tool); the answer, or what became of the approved
calls, is the session's next message. A lost worker's attempt keeps its session and
reattaches to the turn in flight. A failed turn replaces its lane, so the retry starts fresh
with the brief.
"""

from __future__ import annotations

import asyncio
import json
import re
import uuid
from collections.abc import Awaitable, Callable, Collection, Iterable, Mapping, Sequence
from dataclasses import dataclass, field, replace
from datetime import UTC, datetime
from typing import Final, NamedTuple, Protocol, cast

import anthropic
import structlog
from anthropic import AsyncAnthropic
from anthropic.types.beta import FileMetadata
from anthropic.types.beta.beta_managed_agents_custom_skill import BetaManagedAgentsCustomSkill
from daimon.core.capability_tools import WORKFLOW_AUTHORING_TOOLS
from daimon.core.channel_backend import backend_refusal_causes
from daimon.core.checkpoint_prompt import HANDOFF_FILENAME_PREFIX
from daimon.core.config import Settings
from daimon.core.connections.calls import CallDeps
from daimon.core.connections.model import Refused
from daimon.core.connections.turn_line import connections_line
from daimon.core.content_free_logs import marked
from daimon.core.defaults.loader import split_frontmatter
from daimon.core.defaults.ma_index import download_skill_version
from daimon.core.execution_grant import lane_grant
from daimon.core.headless_runner import LaneFiles, StepTurn
from daimon.core.host_memory import HOST_MEMORY_TOOLS
from daimon.core.mux_backend import resource_scope
from daimon.core.output_delivery import MAX_BYTES_CEILING, poll_output_files
from daimon.core.own_tools import candidate_old_names
from daimon.core.routine_delivery import split_run_text
from daimon.core.routine_files import (
    LANE_UNLISTED,
    MAX_FILES,
    STEP_FILE_COLLECTION_FAILURES,
    STEP_FILES_FAILED,
    RoutineFile,
    file_key,
    files_cut_note,
    too_large_to_keep,
)
from daimon.core.skills.ingest import retained_archive_files
from daimon.core.stores import workflow_proposals, workflow_runs
from daimon.core.stores.workflow_run_events import NewEvent, append_events, list_events
from daimon.core.stores.workflow_runs import ApprovedHow, CallOutcome
from daimon.core.stores.workflow_waits import Wait
from daimon.core.tool_safety import (
    DAIMON_SERVER_NAME,
    PROXY_TOOL_NAME,
    SEARCH_TOOL_NAME,
    ToolAnnotations,
    ToolCall,
    ToolSafetyPolicy,
    ToolVerdict,
    unwrap_daimon_call,
)
from daimon.core.turn.approvals import refusal_message
from daimon.core.turn.posture import PolicyApproval, ToolConfirmationResult
from daimon.core.turn.session_skills import read_blip
from daimon.core.turn.state import TextBlock, TurnState, daimon_tool_arguments
from daimon.core.turn.unattended_capabilities import (
    BUILTIN_TOOL_NAMES,
    ServerTool,
    StepSessionRefused,
    StepTools,
)
from daimon.core.workflows import asks, engine, mail_step_storage, step_tools, waits
from daimon.core.workflows.action_step import (
    RULES_CHANNEL,
    ToolClient,
    created_so_far,
    exposed,
    record_waived,
    review_other,
    review_proposals,
    reviewed,
    send_approved,
    send_proposals,
    step_scopes,
    waived,
)
from daimon.core.workflows.brief import (
    NUDGE,
    CompanyTools,
    contained_nudge,
    render_brief,
    step_inputs,
)
from daimon.core.workflows.connected import (
    CONNECTION_CALLS,
    CONNECTION_READS,
    LISTED_STEP_TOOLS,
    BehindOf,
    behind_of,
    connection_address,
    tools_now,
    turn_of_run,
)
from daimon.core.workflows.expressions import ExpressionError
from daimon.core.workflows.lanes import FRESH, agent_of, lane_nodes, lane_skills
from daimon.core.workflows.place import StepPlace
from daimon.core.workflows.preflight import Refusal, check, lookup_provider_refusal
from daimon.core.workflows.runs import (
    ENGINE,
    MAY_HAVE_CHANGED,
    WORKER_STOPPED,
    Park,
    Sessions,
    StepWork,
    Targets,
    key_of,
    lane_of,
    maker_of,
    maybe_changed,
    over_step_budget,
    running_action_work,
    running_agent_node,
    running_agent_work,
)
from daimon.core.workflows.signed_step import ITEM_REFUSED as SIGNED_ITEM_REFUSED
from daimon.core.workflows.signed_step import TEST_REFUSED, item_id, kept_tools, signed_tools
from daimon.core.workflows.spec import (
    ActionNode,
    AgentNode,
    OtherTools,
    WriteScope,
    as_declared,
    contained_words,
    held_tools,
    is_content_free,
    is_declared_lookup,
    is_two_legacy_steps,
    legacy_step,
    parse_duration,
)
from daimon.core.workflows.step_calls import (
    ASKED,
    NOT_RUN,
    call_of,
    call_text,
    outcome_of,
    recorded_text,
)
from daimon.core.workflows.step_errors import SESSION_LOST, Restart, classify_step_error
from daimon.core.workflows.step_session_terms import for_step
from daimon.core.workflows.taint import SkillPin, named_tools, reads_company_data
from daimon.core.workflows.tool_declarations import PROFILE_BUILTINS
from daimon.core.workflows.unattended import (
    CREATED,
    Call,
    StepWrites,
    asks_now,
    created_ids,
    created_paths,
    decide_unattended_call,
    other_tools_of,
    preapproved,
    unset_rule,
    write_rule,
)
from daimon.core.workflows.validate import contained_step_problems
from pydantic import JsonValue
from sqlalchemy.ext.asyncio import AsyncSession

DECIDING_ATTEMPT_LEFT: Final = (
    "This step's worker stopped before the mail was decided. The next attempt starts again."
)

READ_BUILTINS: Final = frozenset({"read", "glob", "grep", "web_fetch", "web_search"})
ITEM_REFUSED: Final = (
    "A lookup step takes only an id: its item is one field, with a plain name, holding a UUID."
)
#: A lookup item's field name goes into the brief of a step that has the web, so it is a
#: name and never free text.
ITEM_FIELD: Final = re.compile(r"^[A-Za-z_][A-Za-z0-9_]{0,63}$")
#: A declared lookup item's value: a UUID in its usual text. `uuid.UUID` also takes braces,
#: `urn:uuid:`, stray hyphens and a trailing newline, and the brief holds the text as given.
ITEM_VALUE: Final = re.compile(r"[0-9a-fA-F]{8}(-[0-9a-fA-F]{4}){3}-[0-9a-fA-F]{12}")
CONTAINED_REFUSED: Final = (
    "This step does not fit its `contained` profile, so it did not start. Publishing it says why."
)
#: For a lookup step whose agent still brings skills or built-ins of its own. Publish cannot
#: see that, so this sentence does not send anyone there.
AGENT_REFUSED: Final = (
    "This step's agent brings skills or tools a lookup step may not hold, so it did not start."
)


def _id_item(item: object, key: str | None = None) -> bool:
    """Whether the item is one field holding a UUID: any other could carry text to a step that
    has the web. A step stored before `contained` names the field (`key`) and takes what
    `uuid.UUID` does; a declared one takes a field like an identifier (`ITEM_FIELD`) and the
    usual text of a UUID (`ITEM_VALUE`)."""
    if not isinstance(item, dict):
        return False
    fields = cast("dict[str, object]", item)
    if len(fields) != 1:
        return False
    [(name, raw)] = fields.items()
    if key is None:
        # `fullmatch`: `$` alone lets a trailing newline through.
        return bool(
            ITEM_FIELD.fullmatch(name) and isinstance(raw, str) and ITEM_VALUE.fullmatch(raw)
        )
    if name != key:
        return False
    try:
        return isinstance(raw, str) and bool(uuid.UUID(raw))
    except ValueError:
        return False


def _contained_refusal(work: StepWork, node: AgentNode) -> str | None:
    """Why a contained step may not start, checked before any session; `node` is as stored.

    A declared step passes the checks publish makes, so a draft's test run holds no more
    than a published one. A step stored before `contained` is held only to what it was
    then: its tools and built-ins are set here (`tools_of`), and a lookup one's item. One
    that lists the marker tools of two old shapes fits neither. What a company server's step may
    use, the gate says next (`AgentStepExecutor._company`)."""
    old = legacy_step(node)
    if old is None:
        if node.contained is None:
            return None
        if contained_step_problems(work.spec, work.step.node_id):
            return CONTAINED_REFUSED
        if signed_tools(node):
            if work.run.mode != "live":
                return TEST_REFUSED
            if item_id(work.context.get("item")) is None:
                return SIGNED_ITEM_REFUSED
        if node.contained.profile == "lookup" and not _id_item(work.context.get("item")):
            return ITEM_REFUSED
    elif is_two_legacy_steps(node):
        return CONTAINED_REFUSED
    elif old.profile == "lookup" and not _id_item(work.context.get("item"), old.item_key):
        return old.item_refused
    return None


#: The mounted personal memory is files; with no way to read them the step cannot use it. No
#: web tools, so memory adds no way for the step to take in or send out data.
MEMORY_BUILTINS: Final = frozenset({"read", "glob", "grep"})
#: Daimon tools a step never calls: no step builds more automation.
AUTHORING_TOOLS: Final = WORKFLOW_AUTHORING_TOOLS | {
    "create_routine",
    "update_routine",
    "delete_routine",
    "set_routine_sandbox_tools",
    "run_routine",
}
#: Why a step's call that would change automation is refused.
AUTOMATION_REFUSAL: Final = "a workflow step cannot change automations."
OWN_TOOLS: Final = frozenset(
    {PROXY_TOOL_NAME, SEARCH_TOOL_NAME, "update_plan", *step_tools.STEP_TOOLS}
)
_DAIMON: Final = frozenset({DAIMON_SERVER_NAME})
#: Why a step's call to a tool that its list leaves out is refused.
LISTED_ONLY: Final = "this step may only use its listed tools."
#: Why a call is refused once a call before it ended the step (`other_tools: stop`).
STOPPED: Final = "it isn't one of the step's approved tools, so the step has ended. Stop here."
#: The ledger's note of the call that ended it, by attempt and tool.
STEP_STOPPED: Final = "step.stopped"
#: Why such a step fails, naming the tool.
OTHER_TOOL: Final = (
    "This step tried to use {}, which isn't one of its approved tools, so it was stopped."
)
#: Why a test run's call outside the approved tools is refused where a live run asks.
ASKS_LIVE: Final = "a live run asks whoever published it about this tool; a test run doesn't."
TIMED_OUT: Final = "This step ran past its timeout ({}). Give it a longer timeout, or less work."
#: Built-ins that open a file. A step with none gets its skills in its brief (`brief_skills`).
FILE_TOOLS: Final = frozenset({"read", "bash"})
#: The most skill text one brief writes out, in all, in characters: about 10,000 tokens.
BRIEF_SKILL_CHARS: Final = 40_000
#: Why a step whose skill can't be read fails, naming the skill.
SKILL_UNREADABLE: Final = (
    "Daimon couldn't read this step's skill {}. Ask an admin to check it in the skill library."
)
#: Why a step fails whose one skill is longer than a brief holds, naming it.
SKILL_TOO_LONG: Final = (
    "The skill {} is too long for this step to read in full. Shorten it, or ask an admin."
)
#: Why a step fails whose skills are together longer than a brief holds, naming them.
SKILLS_TOO_LONG: Final = (
    "The skills {} are too long together for this step to read in full. Shorten them or give"
    " the step fewer skills, or ask an admin."
)
log = structlog.get_logger(__name__)


def changes_automation(tool_name: str, arguments: Mapping[str, object] | None) -> bool:
    """Whether a Daimon call builds or changes automation: an authoring tool, or a new own
    tool's call that can stand for one (`schedule` with `every`, a `schedules` change). A
    call whose arguments cannot tell counts as every tool it could be."""
    return tool_name in AUTHORING_TOOLS or not AUTHORING_TOOLS.isdisjoint(
        candidate_old_names(tool_name, arguments)
    )


class StepFiles(NamedTuple):
    """A step's file refs, and why any file it made was left out."""

    refs: list[dict[str, JsonValue]]
    dropped: tuple[str, ...] = ()


#: A session's output files, less those whose `file_key` its lane held before the step
#: (`LaneFiles`), as Files API refs; the scheduler binds the client.
CollectFiles = Callable[[str, Collection[str]], Awaitable[StepFiles]]


async def session_files(
    client: AsyncAnthropic, session_id: str, earlier: Collection[str] = ()
) -> StepFiles:
    """The files a step's session made, as refs `steps.<id>.files` and asks attach.

    Same listing as a routine's files; a failed listing keeps the step's result and warns.
    """
    try:
        listed = await poll_output_files(client, session_id=session_id, sleep=asyncio.sleep)
    except anthropic.APIError as error:
        log.warning("workflow.step_files_failed", causes=backend_refusal_causes(error))
        return StepFiles([], (STEP_FILES_FAILED,))
    return file_refs(listed.values(), earlier)


def file_refs(listed: Iterable[FileMetadata], earlier: Collection[str] = ()) -> StepFiles:
    """A session's output files as a step's file refs, capped as every step's are, less those
    whose `file_key` is in `earlier` (a shared lane lists them again, kept or not); a file
    over Daimon's size ceiling, or past the cap, is named in `dropped`."""
    refs: list[dict[str, JsonValue]] = []
    dropped: list[str] = []
    made = 0
    for meta in listed:
        if file_key(meta.id) in earlier:
            continue
        if meta.filename.startswith(HANDOFF_FILENAME_PREFIX) or meta.size_bytes <= 0:
            continue
        if meta.size_bytes > MAX_BYTES_CEILING:
            dropped.append(too_large_to_keep(meta.filename, meta.size_bytes))
            continue
        made += 1
        if len(refs) < MAX_FILES:
            refs.append(
                RoutineFile(
                    file_id=meta.id,
                    filename=meta.filename,
                    mime_type=meta.mime_type,
                    size_bytes=meta.size_bytes,
                ).model_dump()
            )
    if made > len(refs):
        dropped.append(files_cut_note(made, len(refs)))
    return StepFiles(refs, tuple(dropped))


@dataclass(frozen=True)
class LaneReply:
    """How one turn ended: its final reply, where the agent posted by itself, and the files a
    provider turn staged while its runtime was live (None: listed from the lane's session), and
    why any it made were not."""

    text: str = ""
    posted: frozenset[str] = frozenset()
    files: tuple[dict[str, JsonValue], ...] | None = None
    #: Why files the turn made were left out of `files`.
    dropped: tuple[str, ...] = ()


def _latest_staged(staged: LaneReply | None, reply: LaneReply) -> LaneReply | None:
    """The latest turn that staged files; one whose listing failed keeps the earlier files
    and adds its warning."""
    if reply.files is None:
        return staged
    if (
        staged is None
        or reply.files
        or not STEP_FILE_COLLECTION_FAILURES.intersection(reply.dropped)
    ):
        return reply
    return replace(staged, dropped=(*staged.dropped, *reply.dropped))


class LaneTurn(Protocol):
    """Admit a step at its place, then drive one turn of it in `session_id` (None: a new
    session), sending `message`."""

    async def admit(self, work: StepWork) -> StepPlace | engine.Failed: ...

    async def __call__(
        self,
        work: StepWork,
        *,
        place: StepPlace,
        message: str,
        session_id: str | None,
        step: StepTurn,
        policy: ToolSafetyPolicy,
    ) -> LaneReply | engine.Failed: ...


def content_free_path_refusal(content_free: bool, *, profile: str | None) -> engine.Failed | None:
    """A provider path runs a deciding step only when its creator consumes issued terms."""
    from daimon.core.turn.runtimes import hosted_backend

    supported = profile is None or bool(
        (backend := hosted_backend(profile)) and backend.mail_session_terms
    )
    if content_free and not supported:
        return engine.Failed(
            "gate",
            mail_step_storage.PATH_UNSUPPORTED_MESSAGE,
            mail_step_storage.PATH_UNSUPPORTED_REASON,
        )
    return None


def content_free_provider_refusal(
    content_free: bool, *, provider: str | None
) -> engine.Failed | None:
    """An unknown provider cannot enter a deciding step before its brief is built."""
    from daimon.core.turn.runtimes import hosted_backend
    from mux.profiles import PROFILES

    if not content_free or provider is None:
        return None
    supported = any(
        (backend := hosted_backend(profile.profile_id)) is not None and backend.mail_session_terms
        for profile in PROFILES.values()
        if profile.provider == provider
    )
    if supported:
        return None
    return engine.Failed(
        "gate",
        mail_step_storage.PATH_UNSUPPORTED_MESSAGE,
        mail_step_storage.PATH_UNSUPPORTED_REASON,
    )


def no_result_message(node: AgentNode) -> str:
    """Why a step that recorded nothing failed, naming the result fields it owed (A16)."""
    if not node.output:
        return "The agent stopped without saying the step was done."
    return f"The agent stopped without giving this step's result: {', '.join(node.output)}."


def replied(node: AgentNode, text: str) -> engine.Succeeded | None:
    """A plain final reply settles a step that recorded nothing: a `NO_POST` line finishes
    it early where it may, and a step with no output fields takes the reply as its summary.
    A contained step ends only with its ending tool."""
    node = as_declared(node)
    if not text.strip() or node.contained is not None:
        return None
    run_text = split_run_text(text)
    if node.can_finish_early and not run_text.post:
        return engine.Succeeded(summary=run_text.record, early=True)
    if node.output:
        return None
    return engine.Succeeded(summary=text[: step_tools.SUMMARY_MAX])


#: The M8 seam: buffer a third-party write as a proposal and answer the paused call.
#: Records a write as a proposal; gets the call and why it needs review.
Propose = Callable[[ToolCall, str | None], Awaitable[ToolConfirmationResult]]


def step_policy(
    policy: ToolSafetyPolicy,
    writes: StepWrites,
    scopes: Sequence[WriteScope] = (),
    *,
    test: bool = False,
    more: Collection[str] = (),
) -> ToolSafetyPolicy:
    """The tool policy a step runs under: the tools it may write, propose or ask about pass
    unattended (rules still deny), as do its scoped tools and `more`; `step_decider` narrows
    each call first. `policy` keeps the operator's. A test run lets through only what it asks
    about."""
    if writes == "policy" and not test:
        return policy
    let = {"ask"} if test else {"allow", "ask", "propose"}
    rules = writes if isinstance(writes, Mapping) else {"*": writes or "refuse"}
    named = [t for t, rule in rules.items() if rule in let]
    named += [*(s.tool for s in scopes), *more]
    allowed = ("*",) if "*" in named else tuple(dict.fromkeys(named))
    return policy.model_copy(update={"unattended_writes": allowed})


def tools_of(
    node: AgentNode, other: OtherTools = "refuse", company: Collection[str] = ()
) -> StepTools:
    """What the step's agent sees. One that may ask for other tools (`other`) sees all of its
    agent's, so it can name them; `step_decider` lets through only the approved ones. `company` are
    a contained step's tools of its company server."""
    node = as_declared(node)
    if node.contained is not None:
        # What it lists and nothing more: not even the step tools, so it ends only with
        # its ending tool. One whose list does not fit its profile holds no built-in either.
        kept = held_tools(node, company)
        return StepTools(
            PROFILE_BUILTINS[node.contained.profile] if kept else frozenset(),
            frozenset(ServerTool(*key.split("/", 1)) for key in kept),
            frozenset(),
        )
    builtins = {"read": READ_BUILTINS, "all": BUILTIN_TOOL_NAMES}.get(
        node.builtins or "none", frozenset[str]()
    )
    listed = None
    if isinstance(node.tools, list):
        listed = frozenset(ServerTool(*key.split("/", 1)) for key in node.tools if "/" in key)
    if node.memory == "personal":
        builtins |= MEMORY_BUILTINS
    if other == "ask":
        return StepTools(builtins, None, OWN_TOOLS | LISTED_STEP_TOOLS | CONNECTION_READS)
    # A listed server may be a connection, whose tools are reached only through these.
    elsewhere = any(t.server != DAIMON_SERVER_NAME for t in listed or ())
    return StepTools(
        builtins, listed, OWN_TOOLS | (LISTED_STEP_TOOLS if elsewhere else frozenset[str]())
    )


def step_session_tools(
    stored: AgentNode, other: OtherTools = "refuse", company: Collection[str] = ()
) -> StepTools:
    """`tools_of` for a step's session; `stored` is the step as stored. A declared `lookup`
    step adds nothing of its agent's (`StepTools.bare`); one stored before `contained` does."""
    return replace(tools_of(stored, other, company), bare=is_declared_lookup(stored))


def _loadable(node: AgentNode, names: Iterable[str]) -> list[str]:
    """`names` less the skills the step may not load: a contained step loads only the
    ones it lists, and one stored before `contained` only the ones it could then."""
    old = legacy_step(node)
    if old is not None:
        return [name for name in names if name in old.skills]
    if node.contained is None:
        return list(names)
    return [name for name in names if name in (node.skills or ())]


def _pins(work: StepWork) -> Mapping[str, SkillPin]:
    return work.catalog.skill_pins if work.catalog is not None else {}


def pinned_skills(work: StepWork, node: AgentNode) -> list[BetaManagedAgentsCustomSkill]:
    """The lane's skills (`lane_skills`) at the versions its version (or test run) pinned;
    for a contained step, only the ones it lists.

    None when no step in the lane can open a file: skills need the read tool, which a
    session holding them keeps, and such a step reads them in its brief (`brief_skills`).
    """
    if not any(opens_files(mate) for mate in lane_nodes(work.spec, work.step.node_id, node)):
        return []
    pins = _pins(work)
    names = _loadable(node, lane_skills(work.spec, work.step.node_id, node))
    return [
        BetaManagedAgentsCustomSkill(type="custom", skill_id=p.id, version=p.version)
        for p in (pins.get(name) for name in names)
        if p is not None
    ]


def opens_files(node: AgentNode) -> bool:
    """Whether the step has a built-in that opens a file, as reading a skill takes."""
    return not FILE_TOOLS.isdisjoint(tools_of(node).builtins)


def brief_skills(work: StepWork, node: AgentNode) -> list[tuple[str, SkillPin]]:
    """The skills a step's brief writes out: those it loads itself, at their pinned versions,
    when it has no built-in to open their files. Its session holds each skill as files, so
    such a step would see only a skill's one-line description."""
    if opens_files(node):
        return []
    pins = _pins(work)
    return [(name, pins[name]) for name in _loadable(node, node.skills or ()) if name in pins]


#: A library skill's text at a pinned version, without its front matter: SKILL.md, the file
#: a skill starts from. The scheduler binds the provider client (`skill_text`).
SkillText = Callable[[uuid.UUID, SkillPin], Awaitable[str]]
#: Skill texts by workspace, skill and version, which never change; a long one is not kept.
_SKILL_TEXTS: dict[tuple[uuid.UUID, str, str], str] = {}
_SKILL_TEXTS_KEPT: Final = 64


async def skill_text(client: AsyncAnthropic, tenant_id: uuid.UUID, pin: SkillPin) -> str:
    """`SkillText` from the workspace's library on Managed Agents, read once per version."""
    key = (tenant_id, pin.id, pin.version)
    if (kept := _SKILL_TEXTS.get(key)) is not None:
        return kept
    scope = resource_scope(tenant_id=str(tenant_id))
    data = await download_skill_version(client, skill_id=pin.id, version=pin.version, scope=scope)
    manifest = retained_archive_files(data)["SKILL.md"].decode("utf-8")
    parts = split_frontmatter(manifest)
    text = (manifest if parts is None else parts[1]).strip()
    if len(text) <= BRIEF_SKILL_CHARS:
        if len(_SKILL_TEXTS) >= _SKILL_TEXTS_KEPT:
            _SKILL_TEXTS.pop(next(iter(_SKILL_TEXTS)))
        _SKILL_TEXTS[key] = text
    return text


def _key(work: StepWork) -> str:
    return key_of(work.step)


def made_in(
    state: TurnState, paths: Mapping[str, Collection[str]]
) -> list[tuple[str, str, list[str]]]:
    """(call id, `server/tool`, ids) for each finished call whose result a `created_by` rule
    reads, from the result's JSON text. A connection's call counts as the tool it ran."""
    made: list[tuple[str, str, list[str]]] = []
    for block in state.content:
        if isinstance(block, TextBlock) or block.status != "complete" or block.is_error:
            continue
        tool = call_of(block).key
        if block.mcp_server_name is None or tool not in paths:
            continue
        ids: list[str] = []
        for item in block.result_content or []:
            if item.type != "text":
                continue
            try:
                value: JsonValue = json.loads(item.text)
            except ValueError:
                continue
            ids += [i for i in created_ids(paths[tool], value) if i not in ids]
        if ids:
            made.append((block.id, tool, ids))
    return made


#: Why a proposal waits, in the words its reviewers read.
_WHY: Final = {
    "untrusted": "Outside data can steer this step.",
    "agent_rule": "This tool asks a person before it runs.",
    "other": "This isn't one of the step's approved tools.",
}


def _rules_channel(place: StepPlace) -> str | None:
    """The channel whose agent tool rules the step's turn runs under (`unattended_posture`)."""
    origin = place.admitted.origin_place if place.admitted is not None else None
    return origin.channel_id if origin is not None else None


def _deny(message: str) -> ToolConfirmationResult:
    return ToolConfirmationResult(allow=False, deny_message=f"{message} {NOT_RUN}")


def step_decider(
    node: AgentNode,
    *,
    attempt_id: uuid.UUID,
    policy: ToolSafetyPolicy,
    writes: StepWrites,
    propose: Propose | None,
    exposed: bool = False,
    test: bool = False,
    scopes: Sequence[WriteScope] = (),
    paths: Mapping[str, Collection[str]] | None = None,
    created: Mapping[str, Collection[str]] | None = None,
    waived: Callable[[str], Awaitable[None]] | None = None,
    behind: BehindOf | None = None,
    keep_made: Callable[[TurnState], Awaitable[None]] | None = None,
    other: OtherTools = "refuse",
    ask_other: Propose | None = None,
    stop: Callable[[str], Awaitable[None]] | None = None,
    stopped: bool = False,
) -> Callable[[PolicyApproval], PolicyApproval]:
    """Wrap the unattended decider with the step's grant, its `tools` list and its `writes`;
    every other call, Daimon's own included, goes through `decide_unattended_call` (`exposed`:
    untrusted data can steer this step in this run); Daimon's own step tools and plan stay open.
    A write to propose or ask about must pass the unattended decider first. A call the agent's
    tool rules ask about is asked of the step's reviewers, where someone reviews it.
    `scopes` are the step's granted `writes_to`; their `created_by` ids are `created` (earlier
    steps) plus what this turn's calls returned at `paths`. `waived` records each write an
    untrusted-input waiver lets through unreviewed; set only when one applies in this run.
    `behind` finds the tool a connection call runs: every rule here is then about that tool.
    `keep_made` saves the ids this turn's calls returned before a change to company data, which
    the server's own check of it reads.
    A tool approved at publish (`preapproved`) needs no other yes. A call outside the approved
    ones does what `other` says: `ask_other` asks whoever published it, and lets the call
    through once they said yes to exactly it; `stop` records it, and ends the step."""
    listed = {k for k in node.tools} if isinstance(node.tools, list) else None
    words = contained_words(node)
    node = as_declared(node)
    contained = node.contained is not None
    # A company data tool is never called by its own server's name.
    held = held_tools(node)
    web = tools_of(node).builtins if contained else frozenset[str]()
    # Daimon's memory tools stand for the built-ins a Claude step reads its memory with.
    memory = not MEMORY_BUILTINS.isdisjoint(tools_of(node).builtins)
    scoped = {s.tool for s in scopes}
    limited = {s.tool for s in node.writes_to or []}
    keeps = tools_of(node, other).own_tools
    ended = stopped
    made: dict[str, set[str]] = {k: set(v) for k, v in (created or {}).items()}
    seen: list[TurnState] = []

    def observe(state: TurnState) -> None:
        seen[:] = [state]
        for _, tool, ids in made_in(state, paths or {}):
            made.setdefault(tool, set()).update(ids)

    def rule_asks(result: ToolConfirmationResult, own: bool) -> bool:
        """The base refused only because an agent rule asks, and a person will see the call:
        never for Daimon's own tools, nor a `review: auto` step's after-turn review."""
        verdict = result.verdict
        return (
            verdict is not None
            and verdict.reason == "agent_rule_ask"
            and not own
            and not (node.review == "auto" and not asks_now(node))
        )

    def said_yes(key: str, verdict: ToolVerdict | None) -> bool:
        """An agent rule asks a person, and publishing the step was that person's yes."""
        asks = verdict is not None and verdict.reason == "agent_rule_ask"
        return asks and not test and preapproved(node, key)

    def wrap(base: PolicyApproval) -> PolicyApproval:
        async def or_ask(
            result: ToolConfirmationResult, inner: ToolCall, own: bool
        ) -> ToolConfirmationResult:
            """A write an agent rule asks about, or a read the step can wait on mid-step, is
            asked of the step's reviewers instead of refused."""
            effect = result.verdict.effect if result.verdict is not None else None
            if (
                propose is not None
                and rule_asks(result, own)
                and (effect == "write" or asks_now(node))
            ):
                return await propose(inner, _WHY["agent_rule"])
            return result

        async def outside(
            inner: ToolCall, own: bool, check: Callable[[], Awaitable[ToolConfirmationResult]]
        ) -> ToolConfirmationResult:
            """A call outside the step's approved tools."""
            nonlocal ended
            if other == "stop" and stop is not None:
                ended = True
                await stop(inner.key)
                return _deny(f"Refused {inner.key}: {STOPPED}")
            if other == "ask" and test:
                return _deny(f"Refused {inner.key}: {ASKS_LIVE}")
            if other != "ask" or ask_other is None:
                return _deny(f"Refused {inner.key}: {LISTED_ONLY}")
            checked = await check()
            if checked.allow or rule_asks(checked, own):
                return await ask_other(inner, _WHY["other"])
            return checked

        async def decide(call: ToolCall) -> ToolConfirmationResult:
            if ended:
                return _deny(f"Refused {call.label}: {STOPPED}")
            inner = unwrap_daimon_call(call, _DAIMON)
            own = inner.server_name == DAIMON_SERVER_NAME
            annotations: ToolAnnotations | None = None
            company_data = False

            async def check() -> ToolConfirmationResult:
                result = await base.decide(call)
                yes = said_yes(inner.key, result.verdict)
                return ToolConfirmationResult(allow=True) if yes else result

            if contained:
                # Its listed tools, each serving only the step it names, and the built-ins
                # it lists under the session's rules. Nothing else is open to it.
                if inner.server_name is None and inner.tool_name in web:
                    return await base.decide(call)
                if inner.key not in held:
                    return _deny(f"Refused {inner.label}: {words}")
                if inner.input.get("step") != str(attempt_id):
                    return _deny(f'Refused {inner.tool_name}: pass step="{attempt_id}".')
                return ToolConfirmationResult(allow=True)
            if own and inner.tool_name in CONNECTION_CALLS and behind is not None:
                if not (outer := await base.decide(call)).allow:
                    return outer
                if other == "ask" and inner.tool_name == "make_change":
                    # Its card reaches nobody in a run, so a yes to it would be lost.
                    return _deny("Refused make_change: call use_tool with the same values.")
                found = await behind(inner)
                if isinstance(found, str):
                    return _deny(found)
                inner, own, verdict = found.call, False, found.verdict
                company_data = found.company_data
                annotations = ToolAnnotations(read_only_hint=found.reads)

                async def check() -> ToolConfirmationResult:
                    allow = verdict.outcome == "allow" or said_yes(inner.key, verdict)
                    message = None if allow else found.asks or refusal_message(inner, verdict)
                    return ToolConfirmationResult(allow, message, verdict=verdict)

            if own:
                if inner.tool_name in step_tools.STEP_TOOLS:
                    if inner.input.get("step") != str(attempt_id):
                        return _deny(f'Refused {inner.tool_name}: pass step="{attempt_id}".')
                    return ToolConfirmationResult(allow=True)
                if changes_automation(inner.tool_name, inner.input):
                    return _deny(f"Refused {inner.tool_name}: {AUTOMATION_REFUSAL}")
            kept = own and (
                inner.tool_name in keeps or (memory and inner.tool_name in HOST_MEMORY_TOOLS)
            )
            named_tool = inner.server_name is not None and not kept
            if named_tool and listed is not None and inner.key not in listed:
                return await outside(inner, own, check)
            if inner.server_name is not None and not (
                own and inner.tool_name in OWN_TOOLS | CONNECTION_READS
            ):
                decision = decide_unattended_call(
                    policy,
                    Call(
                        inner.server_name,
                        inner.tool_name,
                        write_rule(writes, inner.key),
                        test=test,
                        exposed=exposed,
                        waived=waived is not None,
                        annotations=annotations,
                        args=cast("dict[str, JsonValue]", dict(inner.input)),
                        scopes=scopes,
                        created=made,
                        limited=inner.key in limited,
                    ),
                )
                unset = decision.reason == "writes_refused" and unset_rule(writes, inner.key)
                if unset and other != "refuse" and inner.key not in limited:
                    checked = await check()
                    if checked.verdict is not None and checked.verdict.effect == "read":
                        return await or_ask(checked, inner, own)
                    return await outside(inner, own, check)
                # Daimon's server is trusted by the base decider, and a scoped tool or one a
                # `*` rule lets through is allowed by it, so none of those can refuse for us;
                # other refusals of that kind are the base's, which knows a read by its listing.
                # It runs only as a read: an agent rule's allow never sends a write refused here.
                named = isinstance(writes, Mapping) and inner.key in writes
                if decision.verdict == "refuse":
                    hard = own or named or company_data or inner.key in scoped
                    if hard or decision.reason != "writes_refused":
                        return _deny(f"Refused {inner.key}: {decision.message}")
                    checked = await check()
                    if checked.verdict is not None and checked.verdict.effect == "write":
                        refused = _deny(f"Refused {inner.key}: {decision.message}")
                        return refused if checked.allow else checked
                    return await or_ask(checked, inner, own)
                if decision.verdict == "propose":
                    if own:
                        return _deny(
                            f"Refused {inner.key}: Daimon's own writes cannot wait for review."
                        )
                    if company_data:
                        return _deny(
                            f"Refused {inner.key}: a change to company data can't wait for review."
                        )
                    if propose is None:
                        return _deny(f"Refused {inner.key}: proposed writes are not available.")
                    checked = await check()
                    if checked.allow or rule_asks(checked, own):
                        return await propose(inner, _WHY.get(decision.reason or ""))
                    return checked
                if company_data and keep_made is not None and seen:
                    await keep_made(seen[0])
                result = await or_ask(await check(), inner, own)
                if waived is not None and decision.reason == "waived" and result.allow:
                    await waived(inner.key)
                return result
            return await base.decide(call)

        return PolicyApproval(decide=decide, observe=observe if paths else None)

    return wrap


Decider = Callable[[PolicyApproval], PolicyApproval]
AgentIdOf = Callable[[], Awaitable[str]]
"""The Managed Agents id of a step's agent, read only when a call needs it."""


def proposer(
    sm: Sessions, work: StepWork, url_of: Callable[[ToolCall], Awaitable[str | None]]
) -> Propose:
    """Record a third-party write as the step's proposal, sent after review to `url_of`'s
    server; on every provider (`work_decider`)."""

    node = work.node
    assert isinstance(node, AgentNode)

    async def propose(call: ToolCall, reason: str | None) -> ToolConfirmationResult:
        url = await url_of(call)
        if url is None:
            return _deny(f"Refused {call.key}: the agent does not connect it.")
        async with sm.begin() as s:
            added = await workflow_proposals.add_proposal(
                s,
                tenant_id=work.run.tenant_id,
                step_id=work.step.id,
                server_url=url,
                tool=call.key,
                arguments=dict(call.input),
                reason=reason,
            )
        if added is None:
            return _deny(f"Refused {call.key}: this step has proposed all it may.")
        if not asks_now(node):
            return ToolConfirmationResult(allow=False, deny_message=recorded_text(added[0]))
        if added[1].status != "proposed":
            return _deny(f"Refused {call.key}: a person already answered this exact call.")
        return ToolConfirmationResult(allow=False, deny_message=ASKED)

    return propose


def other_asker(sm: Sessions, work: StepWork, attempt_id: uuid.UUID) -> Propose:
    """Ask whoever published the version about one call outside the step's approved tools, and
    once they said yes let exactly that call through, one time. The agent makes it itself, so
    it works for every tool the agent has."""

    async def ask(call: ToolCall, reason: str | None) -> ToolConfirmationResult:
        now = datetime.now(UTC)
        async with sm.begin() as s:
            if await step_tools.recorded(
                s, run_id=work.run.id, key=_key(work), attempt_id=attempt_id
            ):  # a yes could no longer change it
                return _deny(f"Refused {call.key}: this step already has a result.")
            if await maker_of(s, work.run) is None:
                return _deny(f"Refused {call.key}: whoever published this workflow has left.")
            if call.key in (await waits.yeses(s, work.step.id)).always:
                await workflow_runs.mark_send_intent(s, step_id=work.step.id, now=now)
                return ToolConfirmationResult(allow=True)
            added = await workflow_proposals.add_proposal(
                s,
                tenant_id=work.run.tenant_id,
                step_id=work.step.id,
                server_url=workflow_proposals.BY_AGENT,
                tool=call.key,
                arguments=dict(call.input),
                reason=reason,
            )
            if added is None:
                return _deny(f"Refused {call.key}: this step has asked all it may.")
            asked = added[1]
            if asked.status == "approved" and await workflow_proposals.claim_send(
                s, asked.id, now=now
            ):
                # It may change something, so a lost worker never makes it again by itself.
                await workflow_runs.mark_send_intent(s, step_id=work.step.id, now=now)
                return ToolConfirmationResult(allow=True)
        if asked.status != "proposed":
            return _deny(f"Refused {call.key}: a person already answered this exact call.")
        return ToolConfirmationResult(allow=False, deny_message=ASKED)

    return ask


async def _stopped_by(s: AsyncSession, work: StepWork, attempt_id: uuid.UUID) -> str | None:
    """The tool whose call ended this attempt (`other_tools: stop`)."""
    events = await list_events(s, work.run.id, types=[STEP_STOPPED])
    ended = (e.data.get("tool") for e in events if e.data.get("attempt") == str(attempt_id))
    return next((str(tool) for tool in ended), None)


async def work_decider(
    sm: Sessions,
    settings: Settings,
    work: StepWork,
    attempt_id: uuid.UUID,
    propose: Propose | None,
    agent_id: AgentIdOf | None = None,
    keep_made: Callable[[TurnState], Awaitable[None]] | None = None,
    calls: CallDeps | None = None,
) -> tuple[ToolSafetyPolicy, Decider]:
    """The tool policy and decider one step attempt runs under, on every provider: Managed
    Agents decides its calls in the session, another provider's at the server
    (`running_step_decider`). `agent_id` is the step's agent, which may use its person's
    connections; None where a call cannot be one's. `calls` is how those are asked."""
    node = work.node
    assert isinstance(node, AgentNode)
    test = work.run.mode == "test"
    scopes = await step_scopes(sm, settings, work, node)
    other = other_tools_of(work.spec, node)
    policy = step_policy(
        settings.tool_safety,
        node.writes,
        scopes,
        test=test,
        more=("*",) if other == "ask" and not test else (),
    )
    waiver = waived(work)
    async with sm() as s:
        ended = await _stopped_by(s, work, attempt_id) if other == "stop" else None

    async def stop(tool: str) -> None:
        data: dict[str, JsonValue] = {"attempt": str(attempt_id), "tool": tool}
        event = NewEvent(STEP_STOPPED, key_of(work.step), data)
        async with sm.begin() as s:
            await append_events(
                s, run_id=work.run.id, events=[event], actor=ENGINE, at=datetime.now(UTC)
            )

    async def record(tool: str) -> None:
        assert waiver is not None
        await record_waived(sm, work, [tool], waiver, datetime.now(UTC))

    decide = step_decider(
        node,
        attempt_id=attempt_id,
        policy=policy,
        writes=node.writes,
        propose=propose,
        exposed=exposed(work),
        test=test,
        scopes=scopes,
        paths=created_paths(work.spec) if work.run.mode == "live" else {},
        created=await created_so_far(sm, work.run.id) if scopes else None,
        waived=record if waiver is not None else None,
        behind=None if agent_id is None else behind_of(sm, settings, policy, work, agent_id, calls),
        keep_made=keep_made,
        other=other,
        ask_other=other_asker(sm, work, attempt_id),
        stop=stop,
        stopped=ended is not None,
    )
    return policy, decide


async def running_step_decider(
    sm: Sessions,
    settings: Settings,
    *,
    tenant_id: uuid.UUID,
    run_id: uuid.UUID,
    execution_id: uuid.UUID | None,
    url: str | None,
    agent_id: AgentIdOf | None = None,
    calls: CallDeps | None = None,
) -> tuple[ToolSafetyPolicy, Decider] | None:
    """`work_decider` of the agent step running in the lane of `execution_id`, for a provider
    turn's call that reaches the server; a proposal records `url`, or the address of the
    connection behind a call of `agent_id`. None when none runs."""
    async with sm() as s:
        found = await running_agent_work(
            s, settings, tenant_id=tenant_id, run_id=run_id, execution_id=execution_id
        )
    if found is None:
        return None
    work, attempt_id = found

    async def url_of(call: ToolCall) -> str | None:
        if url is not None or agent_id is None:
            return url
        return await connection_address(sm, work.run, await agent_id(), call.server_name or "")

    propose = proposer(sm, work, url_of)
    return await work_decider(sm, settings, work, attempt_id, propose, agent_id, calls=calls)


@dataclass(frozen=True)
class StepLimits:
    """A running step, with the tool policy and the tools it has."""

    work: StepWork
    policy: ToolSafetyPolicy
    tools: StepTools
    #: The calls a person said yes to, by `server/tool`: at publish, or one by one. Of a company
    #: server's tools for contained steps only a change needs one (`agent_safety.step_verdict`).
    approved: frozenset[str] = frozenset()


async def running_step_limits(
    sm: Sessions,
    settings: Settings,
    *,
    tenant_id: uuid.UUID,
    run_id: uuid.UUID,
    execution_id: uuid.UUID | None,
) -> StepLimits | None:
    """The agent step running in the lane of `execution_id`, for a call that its decider has let
    through already. None when none runs."""
    async with sm() as s:
        found = await running_agent_work(
            s, settings, tenant_id=tenant_id, run_id=run_id, execution_id=execution_id
        )
    return None if found is None else await limits_of(sm, settings, found[0])


async def limits_of(sm: Sessions, settings: Settings, work: StepWork) -> StepLimits:
    """The limits every call of this agent step is held to. Of a company server's tools they say
    what the step lists: the connections gate has the rest."""
    node = work.node
    assert isinstance(node, AgentNode)
    scopes = await step_scopes(sm, settings, work, node)
    test = work.run.mode == "test"
    async with sm() as s:
        said = (await waits.yeses(s, work.step.id)).tools
    approved = said | {tool for tool in named_tools(node) if preapproved(node, tool)}
    policy = step_policy(settings.tool_safety, node.writes, scopes, test=test, more=said)
    tools = tools_of(node, other_tools_of(work.spec, node), kept_tools(node))
    return StepLimits(work, policy, tools, frozenset() if test else approved)


async def running_action_limits(
    sm: Sessions,
    settings: Settings,
    *,
    tenant_id: uuid.UUID,
    run_id: uuid.UUID,
    step_id: uuid.UUID | None,
) -> StepLimits | None:
    """Running Action `step_id`, limited to its own tool. None for one that reads no company
    data: its credential never reaches a connection."""
    async with sm() as s:
        found = await running_action_work(
            s, settings, tenant_id=tenant_id, run_id=run_id, step_id=step_id
        )
    node = None if found is None else found[0].node
    if found is None or not isinstance(node, ActionNode):
        return None
    if not reads_company_data(node, found[0].catalog):
        return None
    only = frozenset({ServerTool(*node.tool.split("/", 1))})
    return StepLimits(found[0], settings.tool_safety, StepTools(tool_allowlist=only))


async def running_step_tools(
    sm: Sessions, *, tenant_id: uuid.UUID, run_id: uuid.UUID, execution_id: uuid.UUID | None
) -> StepTools | None:
    """`tools_of` the agent step running in the lane of `execution_id` (`running_agent_node`),
    as its session got them, for Daimon's server to list what that session enables; None when
    none runs. A failed read raises: the listing fails rather than guess. A company server's tools
    are not in it: they are listed apart, by its declaration."""
    async with sm() as s:
        found = await running_agent_node(
            s, tenant_id=tenant_id, run_id=run_id, execution_id=execution_id
        )
    return None if found is None else tools_of(found[1], other_tools_of(*found))


def _plan_text(arguments: Mapping[str, object]) -> str:
    """`update_plan`'s checklist as the step's note."""
    steps = arguments.get("steps")
    marks = {"completed": "[x]", "in_progress": "[>]"}
    lines: list[str] = []
    for row in cast("list[object]", steps) if isinstance(steps, list) else []:
        if isinstance(row, dict):
            item = cast("dict[str, object]", row)
            lines.append(f"{marks.get(str(item.get('status')), '[ ]')} {item.get('step')}")
    return "\n".join(lines)


@dataclass
class _Activity:
    """Activity from the turn as it renders: each tool call with how it went, each plan as a
    note."""

    sm: Sessions
    work: StepWork
    clock: Callable[[], datetime]
    seen: set[str]
    #: Where `created_by` rules find ids in a result, by `server/tool` (live runs).
    paths: Mapping[str, Collection[str]]
    #: One save at a time, so whoever waits for one knows its rows are there.
    saving: asyncio.Lock = field(default_factory=asyncio.Lock)

    async def __call__(self, state: TurnState) -> None:
        async with self.saving:
            await self._save(state)

    async def _save(self, state: TurnState) -> None:
        plans: list[str] = []
        calls: list[tuple[str, ToolCall, CallOutcome | None]] = []
        for block in state.content:
            if isinstance(block, TextBlock):
                continue
            outcome = outcome_of(block)
            if (key := f"{block.id}:{outcome}") not in self.seen:
                calls.append((key, call_of(block), outcome))
            plan = daimon_tool_arguments(block, "update_plan")
            if plan is not None and (key := f"{block.id}:plan") not in self.seen:
                self.seen.add(key)
                if text := _plan_text(plan):
                    plans.append(
                        mail_step_storage.stored(self.work.node, text, mail_step_storage.FIXED_NOTE)
                    )
        made = [m for m in made_in(state, self.paths) if f"{m[0]}:made" not in self.seen]
        if not plans and not calls and not made:
            return
        work = self.work
        async with self.sm.begin() as s:
            for _, call, outcome in calls:
                await workflow_runs.save_call(
                    s,
                    tenant_id=work.run.tenant_id,
                    step_id=work.step.id,
                    call_id=call.tool_use_id,
                    tool=mail_step_storage.tool(
                        work.node, f"{call.server_name or 'sandbox'}/{call.tool_name}"
                    ),
                    arguments=mail_step_storage.stored(work.node, call_text(call.input), "{}"),
                    outcome=outcome,
                    approved=await self._approved(s, call, outcome),
                    now=self.clock(),
                )
            for text in plans:
                await workflow_runs.add_activity(
                    s,
                    tenant_id=work.run.tenant_id,
                    step_id=work.step.id,
                    kind="note",
                    text=text,
                    now=self.clock(),
                )
            # Kept at call time, so a later step's `created_by` rule can name them.
            events = [
                NewEvent(
                    CREATED,
                    _key(work),
                    {
                        "tool": mail_step_storage.tool(work.node, t),
                        "ids": mail_step_storage.stored(work.node, i, []),
                    },
                )
                for _, t, i in made
            ]
            await append_events(s, run_id=work.run.id, events=events, actor=ENGINE, at=self.clock())
        self.seen.update([f"{m[0]}:made" for m in made] + [key for key, _, _ in calls])

    async def _approved(
        self, s: AsyncSession, call: ToolCall, outcome: CallOutcome | None
    ) -> tuple[uuid.UUID | None, ApprovedHow] | None:
        """Who said the call may run, and how; None for one that needed nobody's yes."""
        if outcome not in ("done", "failed"):
            return None
        said = (await waits.yeses(s, self.work.step.id)).of(call.key, call.input)
        if said is not None:
            return said
        node, run = self.work.node, self.work.run
        if run.mode != "live" or not isinstance(node, AgentNode) or not preapproved(node, call.key):
            return None
        return await maker_of(s, run), "publish"


#: The run's step, the tools, and who allows them; says what became of it.
AlwaysAllow = Callable[[StepWork, Sequence[str], uuid.UUID], Awaitable[str]]


@dataclass(frozen=True)
class AgentStepExecutor:
    sm: Sessions
    settings: Settings
    turn: LaneTurn
    #: Records proposed writes and sends them once approved; without it proposals are refused.
    tools: ToolClient | None = None
    collect_files: CollectFiles | None = None
    #: Reads the skills a step that can't open files gets in its brief; None writes none out.
    skill_text: SkillText | None = None
    #: The step's agent and environment (`HeadlessLaneTurn.targets`), for its connections.
    targets: Targets | None = None
    #: Adds a tool to a step for good (`always_allow`); None allows only the one call.
    always: AlwaysAllow | None = None
    #: How to ask a server that lists tools per person what a call does.
    connections: CallDeps | None = None
    clock: Callable[[], datetime] = lambda: datetime.now(UTC)

    async def _connected(self, work: StepWork, node: AgentNode) -> str:
        """The line naming the connections the step can use that its tools reach. A contained step
        on a company server has that server's own tools, never `use_tool`."""
        if self.targets is None or signed_tools(node):
            return ""
        agent_id = (await self.targets(work))[0]
        async with self.sm() as s:
            turn = await turn_of_run(s, work, agent_id)
        listed = tools_of(node, other_tools_of(work.spec, node)).tool_allowlist
        only = None if listed is None else {tool.server for tool in listed}
        return await connections_line(self.sm, self.settings, turn, only=only)

    async def _company(self, work: StepWork, node: AgentNode) -> CompanyTools | engine.Failed:
        """What a contained step may use of its company server now, as the connections gate says it:
        asked once for each start, and for no other step. What may pass by itself is retried."""
        if not signed_tools(node):
            return {}
        found: CompanyTools | Refused = Refused("This process reaches no connections.")
        if self.connections is not None and self.targets is not None:
            agent_id = (await self.targets(work))[0]
            limits = await limits_of(self.sm, self.settings, work)
            found = await tools_now(
                self.connections, work, agent_id, limits.policy, limits.approved
            )
        if not isinstance(found, Refused):
            return found
        log.warning("workflow.step.tools_refused", why=found.text, again=found.again)
        if found.again:
            return engine.Failed(
                "retryable", mail_step_storage.TOOLS_UNREAD, mail_step_storage.TOOLS_UNREAD_REASON
            )
        return engine.Failed(
            "fatal", mail_step_storage.TOOLS_GONE, mail_step_storage.TOOLS_GONE_REASON
        )

    async def __call__(self, work: StepWork) -> engine.Outcome | Park:
        if is_content_free(work.node):
            # Both lane turn implementations run under this context, including their
            # driver tasks and inline session-loss recovery.
            with marked():
                return await self._run(work)
        return await self._run(work)

    async def _run(self, work: StepWork) -> engine.Outcome | Park:
        stored = work.node
        assert isinstance(stored, AgentNode), "the agent executor runs agent nodes"
        node = as_declared(stored)
        if (held := await reviewed(self.sm, work)) is not None:
            return await send_proposals(
                self.sm, self.settings, self.tools, work, held, self.clock()
            )
        key = _key(work)
        attempt_left = DECIDING_ATTEMPT_LEFT if is_content_free(node) else WORKER_STOPPED
        async with self.sm.begin() as s:
            attempt = await workflow_runs.running_attempt(s, work.step.id)
            if attempt is None or attempt.number != work.attempt:
                # This claim was lost, whether or not another opened an attempt since.
                return engine.Failed("retryable", attempt_left, "restarted")
            await workflow_proposals.drop_unanswered(s, work.step.id, before=attempt.started_at)
            lane = lane_of(work)
            session_id = attempt.session_id
            if session_id is None and not is_content_free(node):
                session_id = await workflow_runs.get_lane(s, run_id=work.run.id, lane=lane)
            before = await self._before(s, work, attempt.session_id is not None)
        if is_content_free(node) and attempt.session_id is not None:
            # A deciding attempt has one conversation. Finding it saved means its worker was
            # lost with nothing recorded (`runs` settles what was): the next attempt starts afresh.
            return engine.Failed("retryable", DECIDING_ATTEMPT_LEFT, "restarted")
        if refusal := _contained_refusal(work, stored):
            return engine.Failed("fatal", refusal)
        # After the refusals: terms are never issued for tools the profile does not allow.
        company = await self._company(work, stored)
        if isinstance(company, engine.Failed):
            return company
        terms = for_step(
            stored,
            company,
            run_id=work.run.id,
            step_id=work.step.id,
            execution_id=lane_grant(work.run.id, lane),
        )
        try:
            inputs = step_inputs(node, work.context, self.clock())
        except ExpressionError as err:
            return engine.Failed("fatal", str(err))
        place = await self.turn.admit(work)
        if isinstance(place, engine.Failed):
            return place
        if refused := content_free_provider_refusal(
            is_content_free(node),
            provider=place.admitted.native if place.admitted is not None else None,
        ):
            return refused
        native = place.admitted.native if place.admitted is not None else None
        if refusal := lookup_provider_refusal(stored, provider=native):
            return engine.Failed("gate", refusal.message, refusal.reason)
        # As stored: a step from before `contained` loads only what it could then.
        skills = await self._skills(work, stored)
        if isinstance(skills, engine.Failed):
            return skills
        brief = render_brief(
            work.spec,
            work.step.node_id,
            stored,
            run_number=work.run.number,
            attempt=work.attempt,
            attempt_id=attempt.id,
            context=work.context,
            inputs=inputs,
            untrusted_source=work.run.trigger_kind if work.run.untrusted_inputs else None,
            place=place,
            skills=skills,
            company=company,
        )
        brief = await self._connected(work, node) + brief
        resume = attempt.session_id is not None
        asked = await self._asked(work, attempt.id) if resume else None
        if asked is not None and asked.status == "waiting":
            return Park("question", wait=asked.id)
        message = brief if asked is None else await self._answered(work, key, attempt.id, asked)

        async def on_session(sid: str) -> None:
            async with self.sm.begin() as s:
                if terms is not None:
                    # The run before its attempt, as `runs.reclaim` locks them: the event below
                    # locks the run too, and taken last the two can deadlock.
                    await workflow_runs.get_run(s, work.run.id, lock=True)
                saved = await workflow_runs.set_attempt_session(
                    s,
                    attempt_id=attempt.id,
                    session_id=sid,
                    now=self.clock(),
                    first_only=terms is not None,
                )
                if not saved:
                    raise Restart(attempt_left)
                if not is_content_free(node):
                    await workflow_runs.put_lane(
                        s,
                        tenant_id=work.run.tenant_id,
                        run_id=work.run.id,
                        lane=lane,
                        agent_id=agent_of(work.spec, node) or "",
                        session_id=sid,
                    )
                if not resume:
                    data: dict[str, JsonValue] = {
                        "attempt": str(attempt.id),
                        "session": sid,
                        "brief": brief,
                    }
                    await self._event(s, work, key, step_tools.BRIEF_SENT, data)

        targets = self.targets

        async def agent_id() -> str:
            assert targets is not None, "passed only with targets"
            return (await targets(work))[0]

        paths = created_paths(work.spec) if work.run.mode == "live" else {}
        activity = _Activity(self.sm, work, self.clock, set(), paths)
        policy, decide = await work_decider(
            self.sm,
            self.settings,
            work,
            attempt.id,
            self._proposer(work),
            None if targets is None else agent_id,
            activity,
            self.connections,
        )
        step = StepTurn(
            tools=step_session_tools(stored, other_tools_of(work.spec, node), company),
            decide=decide,
            workflow_run_id=work.run.id,
            workflow_step_id=work.step.id,
            session_terms=terms,
            on_session=on_session,
            resume=resume and asked is None,
            on_render=activity,
            skills=pinned_skills(work, stored),
            before=before,
        )
        result: step_tools.Recorded | None = None
        posted: set[str] = set()
        # The latest provider turn that staged files: each lists the whole session's outputs.
        staged: LaneReply | None = None
        reply = LaneReply()
        for _ in range(waits.MAX_QUESTIONS + 1):
            reply = await self._drive(work, lane, place, message, session_id, step, policy)
            if (
                isinstance(reply, engine.Failed)
                and reply.reason == SESSION_LOST
                and session_id is not None
                and terms is None
            ):
                # The provider dropped the lane's conversation while it waited (A18): its
                # lane is closed, so start afresh from the brief and the latest answer.
                # A new conversation knows nothing of a change, so a person decides.
                async with self.sm() as s:
                    if await maybe_changed(s, work.step, attempt.id):
                        return engine.Unknown(MAY_HAVE_CHANGED)
                again = brief if message == brief else f"{brief}\n\n{message}"
                step = replace(step, resume=False)
                reply = await self._drive(work, lane, place, again, None, step, policy)
            if isinstance(reply, engine.Failed):
                return reply
            if (stopped := await self._stopped(work, attempt.id)) is not None:
                return stopped
            posted |= reply.posted
            staged = _latest_staged(staged, reply)
            result = await self._recorded(work, attempt.id)
            asked = None if result else await self._asked(work, attempt.id)
            if asked is None:  # a complete_step in the same turn waits for the review too
                review = await self._review(work, attempt.id, place)
                if review is not None:
                    return review
            if asked is None:
                break
            if asked.status == "waiting":
                return Park("question", wait=asked.id)
            message = await self._answered(work, key, attempt.id, asked)
            async with self.sm() as s:
                session_id = await workflow_runs.get_lane(s, run_id=work.run.id, lane=lane)
            step = replace(step, resume=False)
        outcome = step_tools.outcome(result) if result is not None else replied(node, reply.text)
        if outcome is None and not is_content_free(node):
            refused = await self._recheck(work)
            if refused is not None:
                return refused
            async with self.sm.begin() as s:
                await self._event(s, work, key, "step.nudged", {"attempt": str(attempt.id)})
                lane_session = await workflow_runs.get_lane(s, run_id=work.run.id, lane=lane)
            nudge = replace(step, resume=False)
            again = contained_nudge(stored) if node.contained is not None else NUDGE
            reply = await self._drive(work, lane, place, again, lane_session, nudge, policy)
            if isinstance(reply, engine.Failed):
                return reply
            if (stopped := await self._stopped(work, attempt.id)) is not None:
                return stopped
            posted |= reply.posted
            staged = _latest_staged(staged, reply)
            result = await self._recorded(work, attempt.id)
            if (review := await self._review(work, attempt.id, place)) is not None:
                return review
            outcome = (
                step_tools.outcome(result) if result is not None else replied(node, reply.text)
            )
        if isinstance(outcome, engine.Succeeded):
            outcome = replace(outcome, posted=tuple(sorted(posted)))
        if isinstance(outcome, engine.Succeeded) and staged is not None:
            outcome = replace(outcome, files=staged.files or (), dropped=staged.dropped)
        elif isinstance(outcome, engine.Succeeded) and self.collect_files is not None:
            async with self.sm() as s:
                made_in = await workflow_runs.get_lane(s, run_id=work.run.id, lane=lane)
            if made_in is not None:
                got = await self.collect_files(made_in, before.keys)
                outcome = replace(outcome, files=tuple(got.refs), dropped=got.dropped)
        if isinstance(outcome, engine.Succeeded) and outcome.dropped:
            log.warning(
                "workflow.step.files_dropped",
                run_id=str(work.run.id),
                count=len(outcome.dropped),
            )
        if node.session == FRESH:
            await self._close_lane(work, lane)
        if outcome is None:
            return engine.Failed("contract", no_result_message(node), reason="no_result")
        if isinstance(outcome, engine.Succeeded):
            review = await review_proposals(
                self.sm,
                self.settings,
                self.tools,
                work,
                outcome,
                self.clock(),
                rules_channel=_rules_channel(place),
            )
            if review is not None:
                return review
        return outcome

    async def _before(self, s: AsyncSession, work: StepWork, sent: bool) -> LaneFiles:
        """What the lane held before the step, which it never takes: its saved snapshot, or
        one its first turn takes. A step that sent with none (in flight at a deploy) takes
        all but the files earlier steps hold, on every attempt."""
        held = frozenset(file_key(i) for i in engine.earlier_file_ids(work.context))
        saved = await workflow_runs.files_before(s, work.step.id)
        if saved is not None or sent:
            if saved is None:
                held |= {LANE_UNLISTED}
                await workflow_runs.save_files_before(s, step_id=work.step.id, keys=held)
            return LaneFiles(held | frozenset(saved or ()))

        async def take(keys: frozenset[str]) -> None:
            async with self.sm.begin() as s:
                await workflow_runs.save_files_before(s, step_id=work.step.id, keys=keys)

        return LaneFiles(held, take)

    async def _stopped(self, work: StepWork, attempt_id: uuid.UUID) -> engine.Failed | None:
        async with self.sm() as s:
            tool = await _stopped_by(s, work, attempt_id)
        if tool is None:
            return None
        return engine.Failed("fatal", OTHER_TOOL.format(tool), reason="other_tool")

    async def _review(
        self, work: StepWork, attempt_id: uuid.UUID, place: StepPlace
    ) -> engine.Outcome | Park | None:
        """A step that asks mid-step waits on its open asks once its turn ends."""
        assert isinstance(work.node, AgentNode)
        if (asked := await review_other(self.sm, work, self.clock(), attempt_id)) is not None:
            return asked
        if not asks_now(work.node):
            return None
        return await review_proposals(
            self.sm,
            self.settings,
            self.tools,
            work,
            None,
            self.clock(),
            attempt_id,
            rules_channel=_rules_channel(place),
        )

    def _proposer(self, work: StepWork) -> Propose | None:
        tools = self.tools
        if tools is None:
            return None

        async def url_of(call: ToolCall) -> str | None:
            return await tools.server_url(work, call.server_name or "")

        return proposer(self.sm, work, url_of)

    async def _drive(
        self,
        work: StepWork,
        lane: str,
        place: StepPlace,
        message: str,
        session_id: str | None,
        step: StepTurn,
        policy: ToolSafetyPolicy,
    ) -> engine.Failed | LaneReply:
        node = work.node
        assert isinstance(node, AgentNode)
        # Each turn is bounded by the step's `timeout`; a question parks between turns, so
        # waiting for an answer never counts against it (A13).
        bound = asyncio.timeout(
            parse_duration(node.timeout).total_seconds() if node.timeout else None
        )
        try:
            async with bound:
                return await self.turn(
                    work,
                    place=place,
                    message=message,
                    session_id=session_id,
                    step=step,
                    policy=policy,
                )
        except Exception as err:  # step boundary: a stopped turn's pending calls never answer
            await self._close_lane(work, lane)
            if isinstance(err, TimeoutError) and bound.expired():
                return engine.Failed("fatal", TIMED_OUT.format(node.timeout), "step_timeout")
            if isinstance(err, StepSessionRefused):
                return engine.Failed("fatal", AGENT_REFUSED)
            failed = classify_step_error(
                err,
                site="workflow.agent_step.turn",
                include_traceback=not is_content_free(node),
            )
            return cast(engine.Failed, mail_step_storage.outcome(node, failed))

    async def _recheck(self, work: StepWork) -> engine.Failed | None:
        """Preflight again before the nudge spends, against what the run and step spent so far."""
        async with self.sm() as s:
            run = await workflow_runs.get_run(s, work.run.id)
            step = await workflow_runs.get_step(s, work.step.id)
            chain = None if run is None else await workflow_runs.chain_budget(s, run)
        if step is not None and (over := over_step_budget(work.spec, step)):
            return over
        if work.place is None or chain is None:
            return None
        refusal = await check(
            self.sm,
            self.settings,
            work.place,
            now=self.clock(),
            budget_usd=chain[0],
            cost_usd=chain[1],
            node_id=work.step.node_id,
        )
        if isinstance(refusal, Refusal):
            return engine.Failed("gate", refusal.message, reason=refusal.reason)
        return None

    async def _asked(self, work: StepWork, attempt_id: uuid.UUID) -> Wait | None:
        async with self.sm() as s:
            return await waits.pending_answer(
                s, run_id=work.run.id, step=work.step, attempt_id=attempt_id
            )

    async def _answered(self, work: StepWork, key: str, attempt_id: uuid.UUID, asked: Wait) -> str:
        """The answer as the session's next message, marked sent so it goes once; a decided
        review first sends the calls a person approved."""
        if waits.kind_of(asked) == waits.PROPOSALS:
            channel = (asked.shown or {}).get(RULES_CHANNEL)
            await send_approved(
                self.sm, self.settings, self.tools, work, self.clock(), channel=channel
            )
            async with self.sm() as s:
                proposals = await workflow_proposals.proposals_of(s, work.step.id)
                comment = await waits.trusted_comment(s, asked, work.run)
            message = waits.calls_message(asked, proposals, attempt_id, comment=comment)
        elif waits.kind_of(asked) == waits.OTHER_TOOLS:
            await self._always(work, asked)
            async with self.sm() as s:
                proposals = await workflow_proposals.proposals_of(s, work.step.id)
            message = waits.other_message(asked, proposals, attempt_id)
        else:
            message = waits.answer_message(asked, attempt_id)
        async with self.sm.begin() as s:
            data: dict[str, JsonValue] = {"attempt": str(attempt_id), "answer": str(asked.id)}
            await self._event(s, work, key, step_tools.BRIEF_SENT, data)
        return message

    async def _always(self, work: StepWork, asked: Wait) -> None:
        """Add the tools the publisher always allows to the step, and say on their card what
        came of it."""
        by = asked.decided_by_account_id
        if asked.decision != waits.ALWAYS or by is None or self.always is None:
            return
        async with self.sm() as s:
            picked = set((asked.shown or {}).get("selected") or [])
            found = await workflow_proposals.proposals_of(s, work.step.id)
        tools = tuple(dict.fromkeys(p.tool for p in found if str(p.id) in picked))
        done = await self.always(work, tools, by)
        async with self.sm.begin() as s:
            await asks.queue_updates(s, asked, done)

    async def _recorded(self, work: StepWork, attempt_id: uuid.UUID) -> step_tools.Recorded | None:
        async with self.sm() as s:
            return await step_tools.recorded(
                s, run_id=work.run.id, key=_key(work), attempt_id=attempt_id
            )

    async def _close_lane(self, work: StepWork, lane: str) -> None:
        assert isinstance(work.node, AgentNode)
        async with self.sm.begin() as s:
            await workflow_runs.put_lane(
                s,
                tenant_id=work.run.tenant_id,
                run_id=work.run.id,
                lane=lane,
                agent_id=agent_of(work.spec, work.node) or "",
                session_id=None,
            )

    async def _skills(
        self, work: StepWork, node: AgentNode
    ) -> list[tuple[str, str]] | engine.Failed:
        """(name, text) of each skill the brief writes out (`brief_skills`). The step works
        from them, so it never starts without one: a skill that can't be read fails it (a
        blip retries), as do skills longer than `BRIEF_SKILL_CHARS` in all."""
        wanted = brief_skills(work, node)
        if not wanted or self.skill_text is None:
            return []
        texts: list[tuple[str, str]] = []
        for name, pin in wanted:
            try:
                texts.append((name, await self.skill_text(work.run.tenant_id, pin)))
            except Exception as err:  # step boundary: the step can't start without its skill
                # A read's blip (a 429, a 5xx, a lost connection the provider marks
                # retryable) is read as every skill read's is, and retries the step.
                if (busy := read_blip(err)) is not None:
                    return classify_step_error(busy, site="workflow.agent_step.skill")
                log.warning(
                    "workflow.step.skill_unreadable",
                    skill_id=pin.id,
                    version=pin.version,
                    error_type=type(err).__name__,
                    causes=backend_refusal_causes(err),
                )
                return engine.Failed("fatal", SKILL_UNREADABLE.format(name), "skill_unreadable")
        sizes = {name: len(text) for name, text in texts}
        if sum(sizes.values()) <= BRIEF_SKILL_CHARS:
            return texts
        log.warning("workflow.step.skills_too_long", chars=sizes)
        alone = [name for name, size in sizes.items() if size > BRIEF_SKILL_CHARS]
        message = (
            SKILL_TOO_LONG.format(alone[0])
            if len(alone) == 1
            else SKILLS_TOO_LONG.format(", ".join(alone or sizes))
        )
        return engine.Failed("fatal", message, "skills_too_long")

    async def _event(
        self, s: AsyncSession, work: StepWork, key: str, type: str, data: dict[str, JsonValue]
    ) -> None:
        if type == step_tools.BRIEF_SENT and "brief" in data:
            data = {
                **data,
                "brief": mail_step_storage.stored(
                    work.node, data["brief"], mail_step_storage.FIXED_BRIEF
                ),
            }
        events = [NewEvent(type, key, data)]
        await append_events(s, run_id=work.run.id, events=events, actor=ENGINE, at=self.clock())
