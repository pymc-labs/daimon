"""Tool-confirmation decisions and policy builders.

The event builders and pending-id calculation are pure. The driver owns sends,
deduplication and cancellation. The generated receiver decider reads the
executing session and its current placement before answering a paused call.

`build_confirmation_events` hardcodes `result="allow"` because it serves
`AutoApprove` only. The per-call posture, `PolicyApproval`, has its own pair:
`tool_calls_for` turns the blocked ids into `ToolCall`s from the folded
state, and `build_decision_events` sends each call's own allow/deny.

The decider builders are the policy shells over
`daimon.core.tool_safety.decide_tool_call`. `unattended_decider` never waits
on anyone; `interactive_decider` hands `ask` verdicts to the adapter's
`ConfirmationHook`. Each takes optional lookups for the call's agent rule and
the call's own MCP annotations (`daimon.core.mcp_tool_annotations`), read only
when they could change the verdict. Neither does I/O of its own — the hook is the only thing
that talks to a platform, and a hook that raises counts as a refusal."""

from __future__ import annotations

import asyncio
import uuid
from collections.abc import Awaitable, Callable, Iterable, Mapping, Sequence
from dataclasses import dataclass, replace
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING

import structlog
from anthropic import APIConnectionError, APIStatusError
from anthropic.types.beta.sessions import BetaManagedAgentsUserToolConfirmationEventParams
from anthropic.types.beta.sessions.beta_managed_agents_session_status_idle_event import StopReason
from daimon.core import door_approval
from daimon.core.approval_gate import ApprovalGate
from daimon.core.confirmation import (
    ApprovedConfirmation,
    CardRefusal,
    ConfirmationHook,
    ServerSkillUpdateCard,
    StalePreview,
    ToolRuleCardReference,
    no_confirmation_surface,
    prompt_for_tool_call,
)
from daimon.core.db_transient import is_database_io_failure
from daimon.core.defaults.metadata import is_private_routine_stamp
from daimon.core.door_approval import (
    REFUSE_ROOM_MENTION,
    REFUSE_WRITE_NEEDS_PERSON,
    REFUSE_WRITE_RETRY,
    WRITE_ALREADY_DONE,
    WRITE_CHECK_FIRST,
)
from daimon.core.features.registry import FEATURES
from daimon.core.features.tool_gate import server_gate_key
from daimon.core.own_tools import candidate_old_names
from daimon.core.stores import agent_tool_rules, server_skills
from daimon.core.tool_safety import (
    DAIMON_SERVER_NAME,
    PAGE_OPENS_WIDER,
    WILDCARD_TOOL,
    WITHHELD_ANNOTATIONS,
    PagePublishDecision,
    ResolvedAgentToolRule,
    SessionAnnotationLookup,
    ToolAnnotations,
    ToolCall,
    ToolSafetyPolicy,
    ToolVerdict,
    annotation_use,
    classify_tool,
    decide_tool_call,
    gate_protected_tool,
    is_publish_call,
    operator_refusal,
    page_opens_wider,
    page_publish_decision,
    proxy_refusal,
    stricter_agent_tool_rule,
    unwrap_daimon_call,
)
from daimon.core.tool_titles import refusal_tool_name
from daimon.core.turn.invocation import person_refusal
from daimon.core.turn.posture import (
    PolicyApproval,
    RequireApproval,
    ToolCallDecider,
    ToolConfirmation,
    ToolConfirmationResult,
)
from daimon.core.turn.state import ToolUseBlock, TurnState
from daimon_door import may_run_under_sitting, needs_exact_card
from mux.errors import ScopeViolation, UnsupportedCapability
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

if TYPE_CHECKING:
    from anthropic import AsyncAnthropic
    from anthropic.types.beta import (
        BetaManagedAgentsMCPServerURLDefinition,
        BetaManagedAgentsSession,
    )
    from daimon.core.config import DoorServer, Settings
    from daimon.core.discord_admission import DiscordAdmission
    from daimon.core.door_execution import ExecutionPin
    from daimon.core.door_issue import IssuedApproval
    from daimon.core.door_registration import DoorRegistration
    from daimon.core.door_selection import DoorChoice
    from daimon.core.place_decision import Restriction
    from daimon.core.session_snapshot import DeclaredReceiver, MaTool, SessionSnapshot
    from daimon.core.stores.domain import ReadStamp, TurnOriginRow
    from daimon.core.turn.admission import Admission
    from daimon.core.turn.file_edits import FileEditCards
    from daimon_door import ToolKind
    from mux.contracts.ids import Scope
    from mux.state.lease import Lease

log = structlog.get_logger(__name__)
RuleLookup = Callable[[ToolCall], Awaitable[ResolvedAgentToolRule | None]]
AnnotationLookup = Callable[[ToolCall], Awaitable[ToolAnnotations | None]]
RuleCardFor = Callable[[ToolCall], ToolRuleCardReference | None]

SkillUpdateLookup = Callable[[ToolCall], Awaitable[ServerSkillUpdateCard | None]]
"""The waiting update a skill-approval call names, read from the mirror."""
PAGE_UNREADABLE = "The page could not be checked. Nothing was published. Try again later."
PagePublishLookup = Callable[[ToolCall], Awaitable[PagePublishDecision]]
"""Whether a page call needs the person's card, and what the card says."""


def channel_for_tool_rules(
    *, platform: str, channel_id: str | None, private_dm_id: str | None
) -> str | None:
    """Use the execution channel; routine privacy does not make it a DM."""
    genuine_dm = private_dm_id is not None and not is_private_routine_stamp(private_dm_id)
    if genuine_dm or channel_id is None:
        return None
    return channel_id.partition(":")[0] if platform == "slack" else channel_id


def skill_update_lookup(
    factory: async_sessionmaker[AsyncSession], *, tenant_id: uuid.UUID
) -> SkillUpdateLookup:
    """Read the mirror a skill-approval call names; `None` when it is gone or moved on."""

    async def _lookup(call: ToolCall) -> ServerSkillUpdateCard | None:
        skill_id, digest = call.input.get("skill_id"), call.input.get("digest")
        if not isinstance(skill_id, str) or not isinstance(digest, str):
            return None
        async with factory() as session:
            mirror = await server_skills.mirror_of_skill(
                session, tenant_id=tenant_id, skill_id=skill_id
            )
        if mirror is None or mirror.pending_digest != digest:
            return None
        return ServerSkillUpdateCard(
            name=mirror.name,
            version=mirror.version_label,
            new_version=mirror.pending_label,
            changes=mirror.pending_changes or {},
        )

    return _lookup


async def admitted_page_publish(
    factory: async_sessionmaker[AsyncSession], admission: Admission, call: ToolCall
) -> PagePublishDecision:
    """`page_publish_decision` for a page call of the admitted turn."""
    from daimon.core.stores.access_policy import load_access_policy

    grant = admission.grant
    if grant is not None:
        refusal = person_refusal(grant.human_invocation, helper=grant.asked_by is not None)
        if refusal is not None:
            # The tool would refuse it after the press, so nobody is asked.
            return PagePublishDecision(False, "page", "", False, refusal)
    slug = call.input.get("slug")
    if grant is None or not isinstance(slug, str):
        return PagePublishDecision(True, "page", "Anyone with the link", True)
    async with factory() as db:
        return await page_publish_decision(
            db,
            tenant_id=grant.tenant_id,
            policy=await load_access_policy(db, tenant_id=grant.tenant_id),
            subject=grant.subject,
            agent=grant.agent,
            origin=grant.run_place,
            hold=grant.hold,
            account_id=admission.account_id,
            chat_admin=admission.is_admin,
            own_dm=grant.is_dm,
            slug=slug,
            args=call.input,
        )


async def _page_change_refusal(
    page_publish_for: PagePublishLookup, call: ToolCall, card: PagePublishDecision
) -> str | None:
    """Why an approved publish may not run after all: the page was opened further, or its
    rules changed, while the card waited."""
    try:
        now = await page_publish_for(call)
    except Exception:
        log.warning("tool_safety.page_publish_read_failed", tool=call.key)
        return PAGE_UNREADABLE
    if now.refusal is not None:
        return now.refusal
    return PAGE_OPENS_WIDER if page_opens_wider(now.readers, card.readers) else None


def agent_rule_lookup(
    factory: async_sessionmaker[AsyncSession],
    *,
    tenant_id: uuid.UUID,
    agent_id: str,
    server_urls: Mapping[str, str],
    channel_id: str | None = None,
    also_urls: Mapping[str, str] | None = None,
) -> RuleLookup:
    """Capture a session's agent and endpoint bindings; read the row per call.

    `also_urls` names a second endpoint a server's rules may be bound to. The
    session re-points a `daimon-mcp` entry that names a foreign URL at the
    deployment's own (`heal_reserved_server`), so a rule saved against either
    address is about the server the session really talks to; the stricter of
    the matches applies.
    """

    async def _lookup(call: ToolCall) -> ResolvedAgentToolRule | None:
        name = call.server_name or ""
        if name not in server_urls and name not in (also_urls or {}):
            return None
        async with factory() as session:

            async def read_key(tool_key: str, url: str, channel: str | None) -> RuleRead[None]:
                rule = await agent_tool_rules.get_for_call(
                    session,
                    tenant_id=tenant_id,
                    agent_id=agent_id,
                    tool_key=tool_key,
                    server_url=url,
                    channel_id=channel,
                )
                return rule, ()

            rule, _ = await resolve_bound_rule(
                call,
                read_key,
                server_urls=server_urls,
                channel_id=channel_id,
                also_urls=also_urls,
            )
            return rule

    return _lookup


type RuleRead[Match] = tuple[ResolvedAgentToolRule | None, tuple[Match, ...]]


async def resolve_bound_rule[Match](
    call: ToolCall,
    read_key: Callable[[str, str, str | None], Awaitable[RuleRead[Match]]],
    *,
    server_urls: Mapping[str, str],
    channel_id: str | None = None,
    also_urls: Mapping[str, str] | None = None,
) -> RuleRead[Match]:
    name = call.server_name or ""
    additional = also_urls or {}
    urls = dict.fromkeys((server_urls.get(name), additional.get(name)))
    resolved: ResolvedAgentToolRule | None = None
    matches: list[Match] = []

    async def read(key: str, url: str, channel: str | None, *, wildcard: bool = False) -> None:
        nonlocal resolved
        rule, rows = await read_key(key, url, channel)
        if wildcard and (rule is None or rule.rule != "deny"):
            return
        resolved = stricter_agent_tool_rule(resolved, rule)
        matches.extend(rows)

    for url in urls:
        if url is None:
            continue
        await read(call.key, url, channel_id)
        if name == DAIMON_SERVER_NAME:
            for old in candidate_old_names(call.tool_name, call.input):
                await read(f"{name}/{old}", url, channel_id)
            if name in additional:
                # A wildcard on the deployment's own server means an agent-wide deny.
                await read(f"{name}/{WILDCARD_TOOL}", url, None, wildcard=True)
    return resolved, tuple(matches)


def origin_rule_lookup(
    factory: async_sessionmaker[AsyncSession],
    origin: TurnOriginRow,
    server_urls: Mapping[str, str],
    *,
    also_urls: Mapping[str, str] | None = None,
) -> RuleLookup:
    """The rules a call relayed for `origin`'s turn reads: its agent's, and its channel's as a
    chat turn's (`channel_for_tool_rules`), never a DM's."""
    from daimon.core.turn_origin import origin_place

    return agent_rule_lookup(
        factory,
        tenant_id=origin.tenant_id,
        agent_id=origin.responder_ma_agent_id,
        server_urls=server_urls,
        also_urls=also_urls,
        channel_id=None
        if origin_place(origin) == "dm"
        else channel_for_tool_rules(
            platform=origin.platform, channel_id=origin.parent_channel_id, private_dm_id=None
        ),
    )


async def daimon_rule_tools_for(
    factory: async_sessionmaker[AsyncSession],
    policy: ToolSafetyPolicy,
    *,
    tenant_id: uuid.UUID | None,
    agent_id: str,
) -> frozenset[str]:
    """The daimon tools this agent has an ask or deny rule on, for a session's tools.

    Empty, with no read, while rules are not applied (`tool_safety.enabled` and
    `agent_rules`). Read once per bind, so a rule added or cleared reaches the
    session's tools hash, and with it the session, on the next turn.
    """
    if (
        tenant_id is None
        or not getattr(policy, "enabled", False)
        or not getattr(policy, "agent_rules", False)
    ):
        return frozenset()
    async with factory() as session:
        return await agent_tool_rules.daimon_rule_tools(
            session, tenant_id=tenant_id, agent_id=agent_id
        )


async def rule_for(
    policy: ToolSafetyPolicy,
    call: ToolCall,
    rules_for: RuleLookup | None,
    *,
    skip: bool = False,
    always: bool = False,
) -> tuple[ResolvedAgentToolRule | None, bool]:
    """`skip` leaves the lookup out: daimon's own server for an agent with no rule on it.
    `always` reads the rule even with the policy or its agent rules off, for a call that a
    rule may only refuse there (`owner_tools`)."""
    if (
        skip
        or (not always and not (policy.enabled and policy.agent_rules))
        or rules_for is None
        or call.server_name is None
    ):
        return None, False
    try:
        return await rules_for(call), False
    except Exception as err:
        log.warning("tool_safety.rule_read_failed", tool=call.key, error=str(err))
        return None, True


async def _annotations(
    policy: ToolSafetyPolicy,
    call: ToolCall,
    trusted_servers: frozenset[str],
    annotations_for: AnnotationLookup | None,
) -> ToolAnnotations | None:
    """The call's own MCP hints, only when they could change the verdict
    (`annotation_use`).

    With no lookup there are no hints and the name decides. A lookup that raises answers
    `None` likewise. Only a session lookup says which servers are trusted: any other
    callable is not asked, and a server the operator listed whose hints this session does
    not trust has its tools taken for writes, since the hint not read might have said so.
    """
    if annotations_for is None:
        return None
    use = annotation_use(
        policy,
        call,
        trusted_servers=trusted_servers,
        lookup=annotations_for if isinstance(annotations_for, SessionAnnotationLookup) else None,
    )
    if use == "none":
        return None
    if use == "withheld":
        return WITHHELD_ANNOTATIONS
    if use == "unread":
        # A listed server this session does not read: a write where a hint could have
        # been read from it before, judged by name where none could.
        assert isinstance(annotations_for, SessionAnnotationLookup)
        stored = await annotations_for.could_have_read(call.server_name or "")
        return WITHHELD_ANNOTATIONS if stored else None
    try:
        hints = await annotations_for(call)
    except Exception as err:
        log.warning("tool_safety.annotations_unavailable", tool=call.key, error=str(err))
        return None
    if use == "tighten" and not (
        hints is not None and (hints.destructive_hint is True or hints.read_only_hint is False)
    ):
        # A pin or a denial under the relay entry's name: the hint may call the tool a
        # write, never a read. Set aside, it leaves a server the operator listed by its
        # attached name where no hint would: a write if a hint could have been read from
        # it before, else judged by name. An attached name not listed was never read.
        assert isinstance(annotations_for, SessionAnnotationLookup)
        name = call.server_name or ""
        if name in policy.trusted_annotations and await annotations_for.could_have_read(name):
            return WITHHELD_ANNOTATIONS
        return None
    return hints


def _log_annotation_allow(
    policy: ToolSafetyPolicy,
    call: ToolCall,
    verdict: ToolVerdict,
    hints: ToolAnnotations | None,
    *,
    attended: bool,
) -> None:
    """Record each call that runs as a read because its server said `readOnlyHint`.

    `by_name` is what the name alone would have made it, so an audit can find
    the calls the hint let through that would otherwise have asked.
    """
    if verdict.outcome != "allow" or verdict.reason != "read" or hints is None:
        return
    if hints.read_only_hint is not True or hints.destructive_hint is True:
        return
    log.info(
        "tool_safety.annotation_read_allowed",
        server=call.server_name,
        tool=call.tool_name,
        attended=attended,
        hint="readOnlyHint",
        by_name=classify_tool(policy, server_name=call.server_name or "", tool_name=call.tool_name),
    )


def _skips_daimon_rules(
    call: ToolCall, trusted_servers: frozenset[str], daimon_rules: bool
) -> bool:
    """Daimon's own server is not looked up for an agent with no rule on it.

    Such an agent keeps today's behaviour on every daimon card, and a paused
    `add_skill`, publish or backend-switch call costs no query.
    """
    # The precomputed rule index covers the reserved name only. Legacy endpoint
    # aliases still need their own name-bound rules read on every paused call.
    return (
        call.server_name == DAIMON_SERVER_NAME
        and call.server_name in trusted_servers
        and not daimon_rules
    )


def _proxied_approval_refusal(
    call: ToolCall, sent_as: str, *, attended: bool, hidden_tools: frozenset[str] = frozenset()
) -> ToolConfirmationResult | None:
    """A tool that waits for the person's Approve, sent through `call_tool`.

    The server refuses it too (`proxy_refusal`); a card here would approve
    nothing, so the model is told at once to call it directly. A tool that a feature
    turned Off here (`hidden_tools`) is not listed, so it is told that instead.
    """
    if call.tool_name == sent_as or (message := proxy_refusal(call.tool_name)) is None:
        return None
    off = call.tool_name in hidden_tools
    if off:
        # Imported here: the feature surface reaches the agent writers, which reach this module.
        from daimon.core.features.surface import turned_off_text

        key = server_gate_key(call.tool_name)
        message = (
            turned_off_text(call.tool_name, FEATURES[key])
            if key is not None
            else f"{call.tool_name} isn't available here. Nothing was done."
        )
    log.info(
        "tool_safety.decided",
        tool=call.key,
        outcome="deny",
        reason="feature_off" if off else "proxied_approval_tool",
        attended=attended,
        via=sent_as,
    )
    return ToolConfirmationResult(allow=False, deny_message=message)


def read_error_verdict(verdict: ToolVerdict, *, attended: bool) -> ToolVerdict:
    if verdict.reason == "denied_by_operator":
        return verdict
    return ToolVerdict(
        outcome="ask" if attended else "deny",
        effect="write",
        reason="write_needs_confirmation" if attended else "unattended_write",
    )


#: Stand-in for a blocked id whose `tool_use` event never reached the folded
#: state (a replay window that missed it). Nobody has seen its server, tool
#: or input, so both deciders refuse it outright — a card for it would ask a
#: person to approve something they cannot see.
_UNKNOWN_TOOL = "unknown"

_UNSEEN_MESSAGE = (
    "Refused: daimon could not see this call's server, tool or input, so nobody could "
    "approve it. It did not run. If it is still needed, call the tool again."
)


def _is_unseen(call: ToolCall) -> bool:
    return call.server_name == _UNKNOWN_TOOL and call.tool_name == _UNKNOWN_TOOL


def _unseen_refusal(call: ToolCall) -> ToolConfirmationResult:
    log.warning("tool_safety.unseen_call_refused", tool_use_id=call.tool_use_id)
    return ToolConfirmationResult(allow=False, deny_message=_UNSEEN_MESSAGE)


_DOOR_ACCESS = ToolConfirmationResult(allow=False, deny_message="You can't use this tool here.")
DOOR_CHECK_UNAVAILABLE = ToolConfirmationResult(
    allow=False,
    deny_message="The check couldn't be completed just now. Nothing ran. Call the tool again once.",
)


DOOR_WRITE_DENIED = ToolConfirmationResult(allow=False, deny_message=REFUSE_WRITE_NEEDS_PERSON)


@dataclass(frozen=True)
class RoomWriteHost:
    discord: DiscordAdmission
    wait: Callable[[IssuedApproval, DoorServer, asyncio.Event], Awaitable[ToolConfirmationResult]]
    file_edits: FileEditCards | None = None
    """Set in a private chat: the cards that ask once before edits to one file."""


def declared_write(
    settings: Settings, server_name: str, tool: str
) -> tuple[DoorRegistration, DoorServer] | None:
    from daimon.core.door_registration import eligible_door_registrations
    from daimon.core.door_selection import door_declaration

    for registration in eligible_door_registrations(settings):
        if registration.name == server_name:
            declaration = door_declaration(settings, registration)
            if declaration is not None and needs_exact_card(dict(declaration.door.tools).get(tool)):
                return registration, declaration
    return None


def _temporary(error: Exception) -> bool:
    if isinstance(error, APIStatusError):
        return error.status_code in (408, 429) or error.status_code >= 500
    return isinstance(error, APIConnectionError) or is_database_io_failure(error)


async def decide_room_write(
    call: ToolCall,
    *,
    host: RoomWriteHost,
    settings: Settings,
    registration: DoorRegistration,
    declaration: DoorServer,
    sessions: async_sessionmaker[AsyncSession],
    client: AsyncAnthropic,
    scope: Scope,
    pin: ExecutionPin,
    asker_user_id: str,
    owner: Lease,
    snapshot: SessionSnapshot,
    stopped: asyncio.Event,
    turn_ends_at: float,
    clock: Callable[[], datetime],
) -> ToolConfirmationResult:
    from daimon.core.door_comparison import installed_door_registration
    from daimon.core.door_issue import IssuedApproval, issue_approval
    from daimon.core.door_selection import declared_door_choice
    from daimon.core.mcp_vault import mounted_room_credential
    from daimon.core.stores.audience_facts import FACTS_WAIT_S

    if (
        snapshot.receiver_vault_id is None
        or not snapshot.declared_receivers
        or call.tool_name
        not in declared_door_choice(registration, declaration, private=pin.private).writes
        or (installed := installed_door_registration(settings, snapshot, registration)) is None
    ):
        return DOOR_WRITE_DENIED
    try:
        loop = asyncio.get_running_loop()
        try:
            async with asyncio.timeout_at(min(loop.time() + FACTS_WAIT_S, turn_ends_at)):
                credential = await mounted_room_credential(
                    client,
                    vault_id=snapshot.receiver_vault_id,
                    tenant_id=pin.tenant_id,
                    account_id=pin.account_id,
                    agent_id=pin.agent_id,
                    grant=pin.grant,
                    receiver=installed.name,
                    url=installed.local_url,
                    asker_user_id=asker_user_id,
                    sessions=sessions,
                    scope=scope,
                    now=clock(),
                    session_kind="private" if pin.private else "room",
                )
        except Exception as error:
            if stopped.is_set() or loop.time() >= turn_ends_at or not _temporary(error):
                raise
            log.info("door.approval_refused", reason="unavailable")
            return ToolConfirmationResult(allow=False, deny_message=REFUSE_WRITE_RETRY)
        if credential is None and not stopped.is_set():
            log.info("door.approval_refused", reason="credential_missing")
        if credential is None or stopped.is_set():
            return DOOR_WRITE_DENIED
        issued = await issue_approval(
            sessions,
            settings=settings,
            discord=host.discord,
            client=client,
            policy=settings.tool_safety,
            owner=owner,
            credential=credential,
            origin_id=pin.origin_id,
            registration=registration,
            call=call,
            turn_ends_at=turn_ends_at,
        )
        if not isinstance(issued, IssuedApproval):
            return ToolConfirmationResult(allow=False, deny_message=issued.title)
        if issued.row.status == "done":
            return ToolConfirmationResult(allow=False, deny_message=WRITE_ALREADY_DONE)
        if issued.row.status in ("claimed", "unconfirmed"):
            return ToolConfirmationResult(allow=False, deny_message=WRITE_CHECK_FIRST)
        if issued.approval is not None:
            return await host.wait(issued, declaration, stopped)
    except Exception as error:
        log.warning("turn.door_approval_unavailable", error_type=type(error).__name__)
    return DOOR_WRITE_DENIED


def installed_read_pause(
    call: ToolCall,
    slot: DeclaredReceiver,
    registration: DoorRegistration | None,
    declaration: DoorServer | None,
    *,
    agent_name: str,
    servers: Sequence[BetaManagedAgentsMCPServerURLDefinition],
    tools: Sequence[MaTool],
    policy: ToolSafetyPolicy,
    private_draft: bool = False,
    private: bool = False,
    file_edit: bool = False,
) -> ToolConfirmationResult:
    """Filter the provider pause for a bound receiver. The relay authorizes the call.

    `file_edit`: the caller asks the person about the file next, before the call goes on."""
    from daimon.core.door_selection import (
        PRIVATE_DRAFT,
        installed_door_choice,
        operator_permits_door_read,
        private_draft_permitted,
        private_write_permitted,
    )

    if (
        registration is None
        or declaration is None
        or agent_name not in declaration.agents
        or call.server_name != slot.name
        or registration.name != slot.name
        or registration.local_url != slot.local_url
        or slot.channel_scoped is not False
    ):
        return _DOOR_ACCESS
    choice = installed_door_choice(
        registration,
        declaration,
        servers=servers,
        tools=tools,
        tool_name=call.tool_name,
        private=private,
    )
    if choice is None:
        return _DOOR_ACCESS
    if call.tool_name == PRIVATE_DRAFT:
        if (
            private_draft
            and PRIVATE_DRAFT in choice.writes
            and private_draft_permitted(policy, server=slot.name)
        ):
            return ToolConfirmationResult(allow=True)
        return _DOOR_ACCESS
    if may_run_under_sitting(dict(declaration.door.tools).get(call.tool_name)):
        if (
            file_edit
            and private
            and call.tool_name in choice.writes
            and private_write_permitted(policy, server=slot.name, tool=call.tool_name)
        ):
            return ToolConfirmationResult(allow=True)
        return _DOOR_ACCESS
    if call.tool_name not in choice.reads or not operator_permits_door_read(
        policy, server=slot.name, tool=call.tool_name, arguments=call.input
    ):
        return _DOOR_ACCESS
    return ToolConfirmationResult(allow=True)


def door_pause(
    call: ToolCall,
    *,
    slot: DeclaredReceiver,
    settings: Settings,
    choice: DoorChoice | None,
    policy: ToolSafetyPolicy,
    restrictions: tuple[Restriction, ...],
    direct_mention_message_id: str | None,
) -> ToolConfirmationResult:
    if _is_unseen(call):
        return ToolConfirmationResult(allow=False, deny_message=_UNSEEN_MESSAGE)
    access = _DOOR_ACCESS
    if call.server_name != slot.name:
        return access
    if direct_mention_message_id is None or not direct_mention_message_id.strip():
        return ToolConfirmationResult(
            allow=False,
            deny_message=REFUSE_ROOM_MENTION,
        )
    if choice is None:
        return access

    from daimon.core.door_selection import door_declaration, operator_permits_door_read
    from daimon.core.place_decision import is_receiver_tool_restricted

    registration = choice.registration
    declaration = door_declaration(settings, registration)
    if (
        declaration is None
        or registration.name != slot.name
        or registration.local_url != slot.local_url
        or declaration.channel_scoped != slot.channel_scoped
        or declaration.channel_scoped is not False
    ):
        return access
    reads = tuple(name for name, kind in declaration.door.tools if kind == "read")
    if (
        call.tool_name not in choice.reads
        or not choice.reads
        or choice.reads != tuple(name for name in reads if name in choice.reads)
    ):
        return access
    declared_kind: ToolKind | None = next(
        (kind for name, kind in declaration.door.tools if name == call.tool_name), None
    )
    operator_allowed = operator_permits_door_read(
        policy, server=slot.name, tool=call.tool_name, arguments=call.input
    )
    decision = door_approval.decide(
        reserved=True,
        verified=True,
        declared=declared_kind,
        denied=not operator_allowed,
        read_only=True,
        explicit_ask=is_receiver_tool_restricted(
            restrictions, server=slot.name, tool=call.tool_name
        ),
        operator_write=False,
        attended_write=False,
        automatic=False,
    )
    if decision is door_approval.Decision.READ:
        return ToolConfirmationResult(allow=True)
    return access


def door_posture(
    posture: PolicyApproval,
    *,
    receivers: tuple[DeclaredReceiver, ...],
    decide: Callable[[ToolCall, DeclaredReceiver], Awaitable[ToolConfirmationResult]],
) -> PolicyApproval:
    async def decide_call(call: ToolCall) -> ToolConfirmationResult:
        if _is_unseen(call):
            return _unseen_refusal(call)
        for slot in receivers:
            if slot.name == call.server_name:
                return await decide(call, slot)
        return await posture.decide(call)

    return PolicyApproval(decide=decide_call, observe=posture.observe)


def refuse_routine_file_edits(
    posture: PolicyApproval, edits: frozenset[tuple[str, str]]
) -> PolicyApproval:
    """Explain a refused edit even if the provider remembered a tool now hidden from it."""

    async def decide_call(call: ToolCall) -> ToolConfirmationResult:
        if (call.server_name, call.tool_name) in edits:
            return DOOR_WRITE_DENIED
        return await posture.decide(call)

    return replace(posture, decide=decide_call)


async def read_pause_stamp(
    sessions: async_sessionmaker[AsyncSession],
    *,
    origin_id: uuid.UUID,
    binding: tuple[str, str, int],
    lease: Lease,
    message_id: str | None,
    author_id: str,
) -> ReadStamp | None:
    """Capture the committed invocation without risking the ordinary execution grant.

    `message_id` is None only for a private chat, whose origin alone names its message."""
    from daimon.core.stores.turn_origins import read_stamp_in

    if message_id is None and not lease.slot.thread.thread_id.startswith("dm:"):
        return None

    try:
        async with sessions() as db:
            stamp = await read_stamp_in(db, origin_id=origin_id, grant=binding[0], lease=lease)
    except Exception as error:
        log.warning("turn.door_stamp_unavailable", error_type=type(error).__name__)
        return None

    if (
        stamp is None
        or stamp.origin_id != origin_id
        or (message_id is not None and stamp.message_id != message_id)
        or stamp.author_id != author_id
        or (stamp.grant, stamp.holder, stamp.fence) != binding
    ):
        return None
    return stamp


async def decide_door_pause(
    call: ToolCall,
    slot: DeclaredReceiver,
    *,
    sessions: async_sessionmaker[AsyncSession],
    settings: Settings | None,
    policy: ToolSafetyPolicy,
    snapshot: SessionSnapshot,
    pin: tuple[ExecutionPin, ReadStamp] | None,
    read_session: Callable[[], Awaitable[BetaManagedAgentsSession]],
    clock: Callable[[], datetime],
) -> ToolConfirmationResult:
    """Decide this generated call using the executing attempt's original invocation."""
    from daimon.core.call_place import of_turn
    from daimon.core.door_comparison import effective_session_matches, installed_door_registration
    from daimon.core.door_execution import ExecutionRefused, stamped_execution_in
    from daimon.core.door_registration import eligible_door_registrations
    from daimon.core.door_selection import (
        door_declaration,
        door_space_allows,
        installed_door_choice,
    )
    from daimon.core.place_decision import Operation, Unreadable, decide_operation

    if _is_unseen(call):
        return _unseen_refusal(call)
    if settings is None or call.server_name != slot.name or slot not in snapshot.receiver_bindings:
        return _DOOR_ACCESS
    if pin is None:
        return door_pause(
            call,
            slot=slot,
            settings=settings,
            choice=None,
            policy=policy,
            restrictions=(),
            direct_mention_message_id=None,
        )

    execution, stamp = pin
    try:
        registrations = [
            entry for entry in eligible_door_registrations(settings) if entry.name == slot.name
        ]
        if len(registrations) != 1:
            return _DOOR_ACCESS
        (registration,) = registrations
        live_registration = installed_door_registration(settings, snapshot, registration)
        declaration = door_declaration(settings, registration)
        if (
            declaration is None
            or execution.agent_name not in declaration.agents
            or live_registration is None
            or live_registration.local_url != slot.local_url
            or slot.channel_scoped is not False
            or declaration.channel_scoped is not False
            or snapshot.ma_agent_id != execution.ma_agent_id
            or snapshot.agent_name != execution.agent_name
            or snapshot.chat_session_id != execution.grant
            or snapshot.mcp_hold is not None
            or snapshot.memory_scope is not None
        ):
            return _DOOR_ACCESS

        # Compare the execution after the provider request, which can outlast a relink.
        live = await read_session()
        async with sessions() as db:
            facts = await stamped_execution_in(db, execution, stamp)
        current = facts.mapping.effective_config
        if (
            current is None
            or current.door_mount is not None
            or current.receiver_bindings != snapshot.receiver_bindings
            or current.receiver_vault_id != snapshot.receiver_vault_id
            or current.receiver_only != snapshot.receiver_only
            or current.agent_version != snapshot.agent_version
            or current.vault_id != snapshot.vault_id
            or current.mcp_hold is not None
            or current.memory_scope is not None
            or facts.origin.own_dm_reach
        ):
            return _DOOR_ACCESS

        if (
            live.archived_at is not None
            or not effective_session_matches(live, facts)
            or type(live.agent.mcp_servers) is not list
            or type(live.agent.tools) is not list
        ):
            return _DOOR_ACCESS
        choice = installed_door_choice(
            live_registration,
            declaration,
            servers=live.agent.mcp_servers,
            tools=live.agent.tools,
            tool_name=call.tool_name,
        )
        if choice is None:
            return _DOOR_ACCESS

        caller = of_turn(
            facts.origin,
            person=execution.account_id,
            asker_user_id=stamp.author_id,
            held=None,
        )
        if (
            caller.kind != "channel"
            or caller.room_id != execution.parent_id
            or caller.thread_id != execution.thread_id
            or not caller.public_thread
            or not caller.attended
        ):
            return _DOOR_ACCESS
        operation = Operation(
            execution.ma_agent_id, registration.name, registration.local_url, call.tool_name
        )
        decision = await decide_operation(sessions, caller, operation, clock=clock)
        if isinstance(decision, Unreadable) and decision.retryable:
            return DOOR_CHECK_UNAVAILABLE
        if not door_space_allows(decision, registration.name):
            return _DOOR_ACCESS
        return door_pause(
            call,
            slot=slot,
            settings=settings,
            choice=choice,
            policy=policy,
            restrictions=decision.restrictions,
            direct_mention_message_id=stamp.message_id,
        )
    except (ExecutionRefused, ScopeViolation, UnsupportedCapability):
        return _DOOR_ACCESS
    except Exception as error:
        # A failed evidence read must never fall through to ordinary approval.
        log.warning("turn.door_pause_unavailable", error_type=type(error).__name__)
        return DOOR_CHECK_UNAVAILABLE


def pending_confirmation_ids(
    stop_reason: StopReason | None,
    *,
    confirmed: set[str],
) -> list[str]:
    """Return `stop_reason.event_ids` not already in `confirmed`.

    Takes the SDK `StopReason` union directly (not the `session.status_idle`
    event that carries it) so this ONE implementation serves both call
    sites that need it: the live consume loop, which has the idle event
    itself, and the eventless-cycle reconnect branch in `driver.py`, which
    only has the folded `TurnState.stop_reason` (the reducer stores the
    same SDK union verbatim). A second, near-identically-named function for
    the reconnect branch is precisely where a reconnect-dedup bug would
    hide — one function, two callers, zero duplicated dedup logic.

    Order is preserved from `stop_reason.event_ids`. Does NOT mutate
    `confirmed` — the caller owns that step, so "which ids did we just
    claim" stays visible at the call site instead of hidden inside this
    function.

    `None` and any non-`requires_action` member return `[]` rather than
    raising, so neither caller needs a pre-check: the live loop already
    knows `terminal_stop_reason(event) == "requires_action"` before
    calling, and the reconnect branch may have folded a `TurnState` whose
    `stop_reason` is `None` or some other member entirely.
    """
    if stop_reason is None or stop_reason.type != "requires_action":
        return []
    return [call_id for call_id in dict.fromkeys(stop_reason.event_ids) if call_id not in confirmed]


def build_confirmation_events(
    ids: Sequence[str],
) -> list[BetaManagedAgentsUserToolConfirmationEventParams]:
    """Build one `user.tool_confirmation` `allow` payload per id, in order."""
    return [
        BetaManagedAgentsUserToolConfirmationEventParams(
            type="user.tool_confirmation",
            result="allow",
            tool_use_id=tool_use_id,
        )
        for tool_use_id in ids
    ]


def tool_calls_for(state: TurnState, ids: Sequence[str]) -> list[ToolCall]:
    """One `ToolCall` per blocked id, from the tool-use blocks in `state`."""
    blocks = {b.id: b for b in state.content if isinstance(b, ToolUseBlock)}
    calls: list[ToolCall] = []
    for tool_use_id in ids:
        block = blocks.get(tool_use_id)
        if block is None:
            calls.append(
                ToolCall(
                    tool_use_id=tool_use_id, server_name=_UNKNOWN_TOOL, tool_name=_UNKNOWN_TOOL
                )
            )
            continue
        calls.append(
            ToolCall(
                tool_use_id=tool_use_id,
                server_name=block.mcp_server_name,
                tool_name=block.name,
                input=dict(block.input),
                permission=block.evaluated_permission
                if block.id.startswith("selfhosted:tool:")
                else None,
            )
        )
    return calls


def build_decision_events(
    decisions: Iterable[tuple[str, ToolConfirmationResult]],
) -> list[BetaManagedAgentsUserToolConfirmationEventParams]:
    """One `user.tool_confirmation` per `(tool_use_id, result)`, in order."""
    events: list[BetaManagedAgentsUserToolConfirmationEventParams] = []
    for tool_use_id, result in decisions:
        if result.allow:
            events.append(
                BetaManagedAgentsUserToolConfirmationEventParams(
                    type="user.tool_confirmation", result="allow", tool_use_id=tool_use_id
                )
            )
            continue
        event = BetaManagedAgentsUserToolConfirmationEventParams(
            type="user.tool_confirmation", result="deny", tool_use_id=tool_use_id
        )
        if result.deny_message:
            event["deny_message"] = result.deny_message
        events.append(event)
    return events


def refusal_message(call: ToolCall, verdict: ToolVerdict) -> str:
    """What the model is told when `call` is refused without a person."""
    if verdict.reason == "denied_by_operator":
        return operator_refusal(call.key)
    name = refusal_tool_name(call.key)
    if verdict.reason == "agent_rule_deny":
        return f"Refused: this agent's tool rule denies {name}. Do not retry it."
    if verdict.reason == "agent_rule_ask":
        return (
            f"Refused: this agent's tool rule requires approval for {name}, "
            "and nobody is here to approve. Do not retry it."
        )
    if verdict.reason == "unattended_publish":
        return (
            f"Refused: {name} publishes, which this agent does only after the "
            "requester approves it, and nobody is here to approve. Do not retry it in this run."
        )
    return (
        f"Refused: {name} changes data outside this conversation and nobody is here to "
        "approve it, so it did not run. Do not retry it in this run; report what you "
        "would have written instead."
    )


def _card_failed_message(call: ToolCall) -> str:
    name = refusal_tool_name(call.key)
    return (
        f"The approval card for {name} could not be shown, so it did not run and the "
        "person did not refuse it. Do not retry it. Tell the person in one line that the "
        "approval card could not be shown, so nothing was changed, and they can ask again."
    )


def _answer_message(call: ToolCall, answer: str) -> str:
    if call.tool_name == "approve_reach":
        from daimon.core.outbound.reach import DECLINED

        log.info("reach.declined", answer=answer)
        return DECLINED
    return not_approved_message(call.key, expired=answer == "expired")


def not_approved_message(
    key: str,
    *,
    expired: bool,
    reviewed_titles: Mapping[str, Mapping[str, str]] | None = None,
) -> str:
    """What the agent is told when a person left or cancelled an approval card."""
    name = refusal_tool_name(key, reviewed_titles=reviewed_titles)
    if expired:
        return (
            f"Nobody approved {name} in time, so it did not run. Do not retry it. "
            "Tell the person in one line: ask again and approve the card when it appears."
        )
    return (
        f"The user denied {name}; it did not run. Do not retry it. Ask them what they want instead."
    )


async def tool_call_verdict(
    policy: ToolSafetyPolicy,
    call: ToolCall,
    *,
    attended: bool,
    trusted_servers: frozenset[str],
    confirmed_tools: frozenset[str],
    agent_rule: ResolvedAgentToolRule | None,
    annotations_for: AnnotationLookup | None = None,
    owner_tools: frozenset[str] = frozenset(),
    routine_approved: bool = False,
) -> ToolVerdict:
    """Decide one attended or unattended call; both deciders come through here.

    `annotation_use` checks operator trust before invoking the callback,
    even if that callback was built for an untrusted server; a callback that is
    not a `SessionAnnotationLookup` is never invoked. Where a trusted or listed
    server gives no usable hint for the tool (no list, a list silent on the tool, a hint
    set aside for a pin under its relay entry's name), `_annotations` says whether the
    name decides or the tool is taken for a write (`mcp_annotation_lookup` states the
    rule).
    """
    hints = await _annotations(policy, call, trusted_servers, annotations_for)
    verdict = decide_tool_call(
        policy,
        call,
        attended=attended,
        trusted_servers=trusted_servers,
        confirmed_tools=confirmed_tools,
        agent_rule=agent_rule,
        annotations=hints,
        owner_tools=owner_tools,
        routine_approved=routine_approved,
    )
    _log_annotation_allow(policy, call, verdict, hints, attended=attended)
    return verdict


def unattended_decider(
    policy: ToolSafetyPolicy,
    *,
    trusted_servers: frozenset[str] = frozenset(),
    confirmed_tools: frozenset[str] = frozenset(),
    rules_for: RuleLookup | None = None,
    daimon_rules: bool = False,
    annotations_for: AnnotationLookup | None = None,
    owner_tools: frozenset[str] = frozenset(),
    routine_approval: Callable[[ToolCall], Awaitable[bool]] | None = None,
    hidden_tools: frozenset[str] = frozenset(),
) -> ToolCallDecider:
    """Decider for runs nobody is watching: reads run, writes are refused
    unless the operator allowed them there. `owner_tools` run as their owner's
    (`tool_safety._decide_tool_call`), and a routine's approved writes as approved
    (`routine_approval`, `daimon.core.routine_approval.approval_for`)."""

    async def _decide(call: ToolCall) -> ToolConfirmationResult:
        if _is_unseen(call):
            return _unseen_refusal(call)
        sent_as = call.tool_name
        call = unwrap_daimon_call(call, trusted_servers)
        if (
            refusal := _proxied_approval_refusal(
                call, sent_as, attended=False, hidden_tools=hidden_tools
            )
        ) is not None:
            return refusal
        rule, read_error = await rule_for(
            policy,
            call,
            rules_for,
            skip=_skips_daimon_rules(call, trusted_servers, daimon_rules),
            always=call.tool_name in owner_tools and call.server_name in trusted_servers,
        )
        verdict = await tool_call_verdict(
            policy,
            call,
            attended=False,
            trusted_servers=trusted_servers,
            confirmed_tools=confirmed_tools,
            agent_rule=rule,
            annotations_for=annotations_for,
            owner_tools=owner_tools,
            routine_approved=routine_approval is not None and await routine_approval(call),
        )
        if read_error:
            verdict = read_error_verdict(verdict, attended=False)
        log.info(
            "tool_safety.decided",
            tool=call.key,
            outcome=verdict.outcome,
            reason=verdict.reason,
            attended=False,
            **({"rule": rule.rule} if verdict.reason.startswith("agent_rule_") and rule else {}),
            **({"via": sent_as} if sent_as != call.tool_name else {}),
        )
        if verdict.outcome == "allow":
            return ToolConfirmationResult(allow=True, verdict=verdict)
        return ToolConfirmationResult(
            allow=False, deny_message=refusal_message(call, verdict), verdict=verdict
        )

    return _decide


CARD_TURN_MARGIN = timedelta(seconds=5)
SKILL_UPDATE_UNREADABLE = "Couldn't load this update. Check the skill again."
#: Too little time left to show a card someone could answer: refuse instead.
NO_TIME_TO_ASK_MESSAGE = (
    "There isn't enough time left to ask for approval here. Ask again to redo it."
)


def card_timeout(policy: ToolSafetyPolicy, *, now: datetime) -> timedelta:
    """How long a card may wait: its policy timeout, never past the running turn's end.

    A card shows its expiry, so it must never promise a time the turn can't keep.
    """
    from daimon.core.turn.ceiling import current_turn_deadline

    timeout = timedelta(seconds=policy.confirmation_timeout_s)
    deadline = current_turn_deadline.get()
    if deadline is None:
        return timeout
    # A little before the turn's end, so the card expires (and says so) before the
    # turn's own cancellation would retire it as stopped.
    return max(timedelta(0), min(timeout, deadline - CARD_TURN_MARGIN - now))


def interactive_decider(
    policy: ToolSafetyPolicy,
    *,
    requester_platform_user_id: str,
    confirm: ConfirmationHook = no_confirmation_surface,
    trusted_servers: frozenset[str] = frozenset(),
    now: Callable[[], datetime] = lambda: datetime.now(UTC),
    confirmed_tools: frozenset[str] = frozenset(),
    rules_for: RuleLookup | None = None,
    rule_card_for: RuleCardFor | None = None,
    daimon_rules: bool = False,
    annotations_for: AnnotationLookup | None = None,
    approval_gate_for: Callable[[], Awaitable[ApprovalGate | None]] | None = None,
    server_urls: Mapping[str, str] | None = None,
    skill_update_for: SkillUpdateLookup | None = None,
    page_publish_for: PagePublishLookup | None = None,
    hidden_tools: frozenset[str] = frozenset(),
) -> ToolCallDecider:
    """Decider for chat: reads run, writes wait for `confirm`.

    `confirm` is the adapter's card hook; the default refuses, which is what a
    surface without cards gets. A hook that raises is logged and the write is
    refused, with words saying the card could not be shown — a write never
    runs because the card failed to post.
    Overrides require an effective server binding and a fresh `approval_gate_for`
    read after classification. A missing or failed read falls back to the card.
    """

    async def _decide(call: ToolCall) -> ToolConfirmationResult:
        if _is_unseen(call):
            return _unseen_refusal(call)
        sent_as = call.tool_name
        call = unwrap_daimon_call(call, trusted_servers)
        if (
            refusal := _proxied_approval_refusal(
                call, sent_as, attended=True, hidden_tools=hidden_tools
            )
        ) is not None:
            return refusal
        rule, read_error = await rule_for(
            policy, call, rules_for, skip=_skips_daimon_rules(call, trusted_servers, daimon_rules)
        )
        verdict = await tool_call_verdict(
            policy,
            call,
            attended=True,
            trusted_servers=trusted_servers,
            confirmed_tools=confirmed_tools,
            agent_rule=rule,
            annotations_for=annotations_for,
        )
        if read_error:
            verdict = read_error_verdict(verdict, attended=True)
        page_decision: PagePublishDecision | None = None
        if call.server_name in trusted_servers and call.tool_name == "artifact_publish":
            try:
                page_decision = (
                    await page_publish_for(call) if page_publish_for is not None else None
                )
            except Exception:
                log.warning("tool_safety.page_publish_read_failed", tool=call.key)
            if page_decision is None:
                page_decision = PagePublishDecision(
                    True, str(call.input.get("title") or "page"), "Anyone with the link", True
                )
            if page_decision.refusal is not None:
                return ToolConfirmationResult(allow=False, deny_message=page_decision.refusal)
            if page_decision.needs_card and verdict.outcome == "allow":
                verdict = ToolVerdict(
                    outcome="ask", effect="write", reason="publish_needs_confirmation"
                )
        protected_name = gate_protected_tool(call.tool_name)
        if (
            policy.enabled
            and not protected_name
            and approval_gate_for is not None
            and call.server_name in (server_urls or {})
            and not read_error
            and verdict.outcome == "ask"
            and verdict.reason == "write_needs_confirmation"
            and bool(call.server_name)
            and call.server_name not in trusted_servers
            and "/" not in call.server_name
        ):
            # The admission value is diagnostic only. Re-read after all rule and
            # annotation awaits, immediately before granting automatic authority.
            try:
                gate = await approval_gate_for()
            except Exception:
                log.warning("tool_safety.gate_override_read_failed", tool=call.key)
                gate = None
            if gate is not None and gate.value == "off" and gate.set_by:
                log.info(
                    "tool_safety.gate_override_allowed",
                    tool=call.key,
                    outcome="allow",
                    reason="approval_gate_off",
                    attended=True,
                    scope=gate.scope,
                    set_by=gate.set_by,
                    tenant_id=str(gate.tenant_id) if gate.tenant_id is not None else None,
                )
                return ToolConfirmationResult(allow=True)
        log.info(
            "tool_safety.decided",
            tool=call.key,
            outcome=verdict.outcome,
            reason=verdict.reason,
            attended=True,
            **({"rule": rule.rule} if verdict.reason.startswith("agent_rule_") and rule else {}),
            **({"via": sent_as} if sent_as != call.tool_name else {}),
        )
        if verdict.outcome == "allow":
            return ToolConfirmationResult(allow=True)
        if verdict.outcome == "deny":
            return ToolConfirmationResult(allow=False, deny_message=refusal_message(call, verdict))
        asked = now()
        timeout = card_timeout(policy, now=asked)
        if timeout < CARD_TURN_MARGIN:
            # Never post a card that is already as good as expired.
            log.info("tool_safety.no_time_to_ask", tool=call.key)
            return ToolConfirmationResult(allow=False, deny_message=NO_TIME_TO_ASK_MESSAGE)
        skill_update: ServerSkillUpdateCard | None = None
        if call.tool_name == "approve_server_skill_update" and call.server_name in trusted_servers:
            try:
                skill_update = None if skill_update_for is None else await skill_update_for(call)
            except Exception:
                # Named boundary: a failed read means no card, so the call is denied below.
                log.warning("tool_safety.skill_update_read_failed", tool=call.key)
            if skill_update is None:
                # Approving what the card cannot show would be approving unseen changes.
                return ToolConfirmationResult(allow=False, deny_message=SKILL_UPDATE_UNREADABLE)
        try:
            prompt = prompt_for_tool_call(
                call,
                requester_platform_user_id=requester_platform_user_id,
                now=asked,
                timeout=timeout,
                trusted_servers=trusted_servers,
                server_skill_update=skill_update,
                page_publish=page_decision,
            )
            if policy.enabled and policy.agent_rules:
                prompt = prompt.model_copy(update={"tool_rules_enabled": True})
            if (
                policy.enabled
                and policy.agent_rules
                and verdict.reason == "write_needs_confirmation"
                and not read_error
                and call.server_name not in trusted_servers
                and rule_card_for is not None
            ):
                prompt = prompt.model_copy(update={"tool_rule": rule_card_for(call)})
            if call.tool_name == "approve_reach":
                log.info("reach.approval_requested", title=prompt.title)
            response = await confirm(prompt)
        except Exception as err:
            # Named boundary: prompt validation and the adapter's card must
            # both succeed before the write may run.
            log.warning("tool_safety.confirm_failed", tool=call.key, error=str(err))
            if isinstance(err, StalePreview):
                # The agent moved since the preview (another change this turn): a new
                # preview and confirm fix it, so never "do not retry" (J5).
                return ToolConfirmationResult(allow=False, deny_message=str(err))
            if isinstance(err, CardRefusal):
                # Worded for the person (e.g. another switch landed first): pass it on.
                return ToolConfirmationResult(allow=False, deny_message=str(err))
            return ToolConfirmationResult(allow=False, deny_message=_card_failed_message(call))
        answer = response.answer if isinstance(response, ApprovedConfirmation) else response
        log.info("tool_safety.answered", tool=call.key, answer=answer)
        if answer == "approved":
            if page_decision is not None and page_publish_for is not None:
                changed = await _page_change_refusal(page_publish_for, call, page_decision)
                if changed is not None:
                    if isinstance(response, ApprovedConfirmation):
                        await response.retire_unsent()
                    return ToolConfirmationResult(allow=False, deny_message=changed)
            if policy.enabled and policy.agent_rules and rules_for is not None:
                latest, read_failed = await rule_for(
                    policy,
                    call,
                    rules_for,
                    skip=_skips_daimon_rules(call, trusted_servers, daimon_rules),
                )
                if read_failed or (latest is not None and latest.rule == "deny"):
                    if isinstance(response, ApprovedConfirmation):
                        await response.retire_unsent()
                    return ToolConfirmationResult(
                        allow=False,
                        deny_message=(
                            refusal_message(
                                call,
                                ToolVerdict(
                                    outcome="deny", effect="write", reason="agent_rule_deny"
                                ),
                            )
                            if not read_failed
                            else "Refused: could not check this agent's rule for "
                            f"{refusal_tool_name(call.key)}."
                        ),
                    )
            return ToolConfirmationResult(
                allow=True,
                retire_unsent=response.retire_unsent
                if isinstance(response, ApprovedConfirmation)
                else None,
                on_card=True,
            )
        return ToolConfirmationResult(allow=False, deny_message=_answer_message(call, answer))

    return _decide


def chat_tool_confirmation(
    policy: ToolSafetyPolicy,
    *,
    requester_platform_user_id: str,
    confirm: ConfirmationHook | None,
    attended: bool = True,
    trusted_servers: frozenset[str] = frozenset(),
    asks_before_publishing: bool = False,
    confirmed_tools: frozenset[str] = frozenset(),
    rules_for: RuleLookup | None = None,
    rule_card_for: RuleCardFor | None = None,
    annotations_for: AnnotationLookup | None = None,
    daimon_rules: bool = False,
    provider_permissions: bool = False,
    approval_gate_for: Callable[[], Awaitable[ApprovalGate | None]] | None = None,
    server_urls: Mapping[str, str] | None = None,
    skill_update_for: SkillUpdateLookup | None = None,
    page_publish_for: PagePublishLookup | None = None,
    hidden_tools: frozenset[str] = frozenset(),
) -> ToolConfirmation:
    """Posture for a chat turn.

    Disabled keeps `RequireApproval`, as before, unless the session asks
    before publishing (`decide_tool_call`). `attended=False` is a chat turn
    nobody asked for just now (a wake continuing earlier work): it gets the
    unattended rules even though it renders into a thread.
    """
    if (
        not policy.enabled
        and not asks_before_publishing
        and not confirmed_tools
        and not provider_permissions
    ):
        return RequireApproval()
    decide = (
        interactive_decider(
            policy,
            requester_platform_user_id=requester_platform_user_id,
            confirm=confirm if confirm is not None else no_confirmation_surface,
            trusted_servers=trusted_servers,
            confirmed_tools=confirmed_tools,
            rules_for=rules_for,
            rule_card_for=rule_card_for,
            annotations_for=annotations_for,
            daimon_rules=daimon_rules,
            approval_gate_for=approval_gate_for,
            server_urls=server_urls,
            skill_update_for=skill_update_for,
            page_publish_for=page_publish_for,
            hidden_tools=hidden_tools,
        )
        if attended
        else unattended_decider(
            policy,
            trusted_servers=trusted_servers,
            confirmed_tools=confirmed_tools,
            rules_for=rules_for,
            annotations_for=annotations_for,
            daimon_rules=daimon_rules,
            hidden_tools=hidden_tools,
        )
    )
    if not policy.enabled and not provider_permissions:
        decide = _selected_only(
            decide,
            trusted_servers=trusted_servers,
            confirmed_tools=confirmed_tools,
            asks_before_publishing=asks_before_publishing,
        )
    return PolicyApproval(decide=decide)


def _selected_only(
    decide: ToolCallDecider,
    *,
    trusted_servers: frozenset[str],
    confirmed_tools: frozenset[str],
    asks_before_publishing: bool,
) -> ToolCallDecider:
    """Tool safety off: only explicitly selected calls are decided; others are
    refused, as `RequireApproval` would have ended the turn before it ran."""

    async def _decide(call: ToolCall) -> ToolConfirmationResult:
        if _is_unseen(call):
            return _unseen_refusal(call)
        if (
            (asks_before_publishing and is_publish_call(call, trusted_servers))
            or (
                asks_before_publishing
                and call.server_name in trusted_servers
                and call.tool_name == "artifact_publish"
            )
            or (call.server_name in trusted_servers and call.tool_name in confirmed_tools)
        ):
            return await decide(call)
        name = refusal_tool_name(call.key)
        return ToolConfirmationResult(
            allow=False,
            deny_message=f"Refused: {name} waits for an approval nobody here can give, "
            "so it did not run. Do not retry it.",
        )

    return _decide
