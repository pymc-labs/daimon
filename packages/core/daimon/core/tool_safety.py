"""Pure read/write classification and per-call decisions for attached tools.

An agent can reach third-party MCP servers (Linear, Notion, a CRM) whose
tools change shared records. Managed Agents runs those tools inside its own
sandbox, so the only place daimon can stand between the model and a write is
the platform's per-toolset `permission_policy`: with `always_ask`, MA pauses
the session on a `requires_action` idle before each call and waits for a
`user.tool_confirmation`. This module decides what that confirmation says.

Three questions, each a total function of its arguments:

- `classify_tool` — is this tool a read or a write? An operator override wins,
  then the tool's own MCP annotations when the caller has them (a destructive
  hint is always a write; a read-only hint alone is a read), then the verb
  the tool name starts with. Anything still unknown is a write: an unfamiliar
  tool is assumed to change something.
- `decide_tool_call` — given that class and whether a person is present,
  allow, ask the person, or deny. Reads run; writes ask in chat; writes in an
  unattended run (routine, wake, smoke) are denied unless the operator allowed
  that server or tool there; a server or tool on the deny list never runs.
- `toolset_permission_policy` — which MA policy a toolset carries, so the
  pause above happens at all. Daimon's own server keeps `always_allow`: its
  tools are daimon code with their own authorization (`operation_policy`).
  "Daimon's own" is verified, not a name match: see `trusted_servers_for`
  and `heal_reserved_server`.
  `session_tools_for_policy` applies it to a session's tool list, which
  `create_session` sends as a per-session override. Confirmed daimon tools
  still ask, including: `add_skill`, once its input names the reviewed `content_hash`
  (`CONFIRMED_DAIMON_TOOLS`), since it puts new files in front of everyone
  the agent answers. A run nobody watches never confirms one, whatever
  `unattended_writes` allows. Daimon's `PUBLISH_TOOLS` ask too in a session
  that asks before publishing (an agent with a rule, `AgentPermissions.publishes`),
  tool safety on or off.
- Agent tool rules reach daimon's own tools too (`agent_rules` on). A rule
  `daimon-mcp/<tool>` of `ask` or `deny` makes the session ask on that tool
  and on the `call_tool` proxy (`daimon_rule_tools`), and the driver reads the
  call through the proxy (`unwrap_daimon_call`) to apply the rule: `deny`
  refuses, `ask` waits for the card (refused when nobody is here), and a call
  with no rule, or an `allow` rule, runs without a card. Precedence on a
  daimon tool: the operator's deny of a confirmed write, then an agent `deny`,
  then the fixed gates (`PUBLISH_TOOLS`, `CONFIRMED_DAIMON_TOOLS`), then an
  agent `ask`. A rule never loosens a fixed gate.

With `enabled=False`, ordinary toolsets stay `always_allow`.
Person-only actions, including watch creation, resume and key rotation, retain
their confirmation cards regardless of that switch.

Pure module — no I/O, no clock, no settings lookup. The shells (session
create, turn driver, adapter cards) read a policy value and a `ToolVerdict` from here
and keep their own copy and I/O.
"""

from __future__ import annotations

import re
import uuid
from collections.abc import Awaitable, Callable, Collection, Iterable, Mapping, Sequence
from contextlib import suppress
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any, Final, Literal, cast, get_args

from daimon.core.daimon_actions import DAIMON_ACTIONS_SERVER, daimon_action
from daimon.core.mcp_server_url import is_session_mcp_url, same_mcp_endpoint
from daimon.core.own_tools import ACTION_STEP_TOOLS, candidate_old_names
from pydantic import BaseModel, ConfigDict, Field, ValidationError

if TYPE_CHECKING:
    from daimon.core.access_policy import TenantAccessPolicy
    from daimon.core.authz import AgentRef, Place, Subject
    from daimon.core.turn_hold import TurnHold
    from sqlalchemy.ext.asyncio import AsyncSession

__all__ = [
    "DeclaredPolicy",
    "APPROVAL_SKIPPABLE_TOOLS",
    "APPROVAL_TOOLS",
    "CARDED_TOOLS",
    "COMPUTE_APPROVAL_TOOLS",
    "CONFIRMED_DAIMON_TOOLS",
    "REACH_APPROVAL_TOOLS",
    "DELETE_APPROVAL_TOOLS",
    "RENAMED_DAIMON_TOOLS",
    "WATCH_APPROVAL_TOOLS",
    "ROUTINE_APPROVABLE_TOOLS",
    "WATCH_CONFIRMED_TOOLS",
    "DAIMON_SERVER_NAME",
    "OPEN_TOOL_SAFETY",
    "PUBLISH_TOOLS",
    "PERMISSION_SETTER_TOOLS",
    "SERVER_SEPARATOR",
    "PermissionPolicyType",
    "ToolAnnotations",
    "ToolCall",
    "ToolEffect",
    "ToolSafetyPolicy",
    "ToolVerdict",
    "VerdictReason",
    "backend_switch_tools",
    "PROVIDER_MOVE_TOOLS",
    "ProviderMoveTool",
    "get_mcp_server_name_rejection",
    "microsoft_send_tools",
    "classify_tool",
    "daimon_endpoint",
    "decide_tool_call",
    "has_confirmation_gate",
    "gate_protected_tool",
    "heal_reserved_server",
    "SessionAnnotationLookup",
    "WITHHELD_ANNOTATIONS",
    "annotation_use",
    "proxy_refusal",
    "unwrap_daimon_call",
    "session_tools_for_policy",
    "toolset_permission_policy",
    "with_current_tool_names",
    "trusted_servers_for",
]

#: The search transform's proxy: a chat identity lists `search_tools`,
#: `call_tool` and the `APPROVAL_TOOLS`, and runs everything else as
#: `call_tool(name=<tool>, arguments=<input>)`.
PROXY_TOOL_NAME = "call_tool"
SEARCH_TOOL_NAME = "search_tools"
#: `daimon-mcp/*`: an agent-wide `deny` on every daimon tool. Never a tool name:
#: it gates the proxy, but gets no config of its own.
WILDCARD_TOOL = "*"

ToolEffect = Literal["read", "write"]
PermissionPolicyType = Literal["always_allow", "always_ask"]
VerdictReason = Literal[
    "protected_tool_name",
    #: Enforcement is off for this deployment.
    "disabled",
    #: Not a third-party MCP tool (sandbox tools, daimon's own server).
    "not_attached",
    "read",
    #: A write while a person is present: they are asked first.
    "write_needs_confirmation",
    #: A write in a run nobody is watching, on a server or tool the operator
    #: allowed there.
    "unattended_write_allowed",
    #: A write in a run nobody is watching, not allowed there.
    "unattended_write",
    #: The operator put this server or tool on the deny list.
    "denied_by_operator",
    #: Publishing from a session that asks first, while a person is present.
    "publish_needs_confirmation",
    #: Publishing from a session that asks first, in a run nobody is watching.
    "unattended_publish",
    "agent_rule_allow",
    "agent_rule_ask",
    "agent_rule_deny",
    #: A confirmed write whose card an admin's approval setting skips, in an attended
    #: turn, after every deny and ask rule had its say (`approval_skipped_tools`).
    "approval_skipped",
    #: A confirmed write in a run nobody watches, whose owner the agent-chat rule counts as
    #: present (`owner_tools`), after every deny and ask rule had its say.
    "agent_chat_owner",
    #: A confirmed write in a routine whose approval at its revision
    #: covers it (`daimon.core.routine_approval`), after every deny and ask rule.
    "routine_approved",
]


class ResolvedAgentToolRule(BaseModel):
    """A stored rule after tenant, agent and endpoint binding have matched."""

    model_config = ConfigDict(frozen=True)

    rule: Literal["allow", "ask", "deny"]
    scope: Literal["chat", "chat_and_routines"] = "chat"


def stricter_agent_tool_rule(
    first: ResolvedAgentToolRule | None, second: ResolvedAgentToolRule | None
) -> ResolvedAgentToolRule | None:
    """Combine matching agent-wide and channel rules, keeping the stricter one."""
    if first is None:
        return second
    if second is None:
        return first
    rank = {"allow": 0, "ask": 1, "deny": 2}
    if rank[first.rule] != rank[second.rule]:
        return first if rank[first.rule] > rank[second.rule] else second
    if first.scope == "chat" or second.scope == "chat":
        return first.model_copy(update={"scope": "chat"})
    return first


#: Name of the deployment's own MCP server entry on every agent. Same value as
#: `daimon.core.defaults.mcp_merge.DAIMON_MCP_SERVER_NAME`; repeated here so
#: this module (and `config`, which imports it) does not pull the defaults
#: package in. A test holds the two equal.
DAIMON_SERVER_NAME: Final[str] = "daimon-mcp"
#: What a record calls a tool a contained step's model made up. No server may have one so named.
UNLISTED_TOOL: Final[str] = "unlisted_tool"

#: `unattended_writes` entry that allows every write in unattended runs.
ANY_KEY: Final[str] = "*"

#: Joins a server and a tool in `server/tool` keys. A server name never holds
#: it: attaching one is refused, so the first `/` of a key always ends the
#: server. A call on a server that holds it anyway (attached before the
#: refusal) matches no key reliably, and `decide_tool_call` never allows it.
SERVER_SEPARATOR: Final[str] = "/"

#: Tools that undo or change something for a person or the workspace, and run only on
#: the person's card in chat, keyed to the input field every call carries.
#: Each is a write whatever it is given, so every call asks.
CARDED_TOOLS: Final[Mapping[str, str]] = {
    "remove_my_data": "kind",
    "revoke_web_link": "kind",
    "delete_allowance": "allowance_id",
    "update_web_person": "person_id",
    "set_agent_web_access": "agent_id",
    "change_workspace_settings": "origin_context_id",
    "change_setting": "origin_context_id",
    "revert_agent": "agent_id",
    "set_agent_owners": "agent_id",
    "restore_library_skill_version": "skill_id",
    "approve_server_skill_update": "skill_id",
    "use_my_connections": "origin_context_id",
    "make_change": "tool",
    "change_connection": "connection",
    "remove_connection": "connection",
    "share_connection": "connection",
    "pick_message_admins": "people",
    "share_agent": "agent",
}

#: The carded tools that widen who reaches a connection or what it may do, delete one, or choose
#: which admins are messaged about them and other requests.
CONNECTION_MANAGE_TOOLS: Final[frozenset[str]] = frozenset(
    {
        "change_connection",
        "remove_connection",
        "share_connection",
        "pick_message_admins",
        "share_agent",
    }
)

#: The carded tools about connections. Their cards name what the database says, so each needs
#: `daimon.core.connections.agent_safety.connection_card`.
CONNECTION_CARD_TOOLS: Final[frozenset[str]] = CONNECTION_MANAGE_TOOLS | {
    "use_my_connections",
    "make_change",
}

#: The carded tools an agent needs to use a connection. `call_tool` reaches `use_tool` but
#: refuses these, so with tool safety on a toolset that turns `call_tool` on by name gets
#: them too (`listed_asks`).
LISTED_WITH_PROXY: Final[frozenset[str]] = frozenset({"use_my_connections", "make_change"})

#: Daimon's own server's writes that wait for a press and that a routine may run under an
#: admin's approval at its revision (`routine_approval`): tool name to the input that names
#: what it acts on. None today. Every session asks on them.
ROUTINE_APPROVABLE_TOOLS: Final[Mapping[str, str]] = {}

#: Daimon's own tools that wait for the card like a third-party write, keyed
#: to the input field whose presence makes the call the write. Without it the
#: call only previews, and runs. With it, an unattended run is always refused.
CONFIRMED_DAIMON_TOOLS: Final[Mapping[str, str]] = {
    **CARDED_TOOLS,
    "compute_launch_session": "template",
    "compute_extend_session": "hours",
    "start_long_job": "command",
    "create_watch": "source",
    "resume_watch": "watch_id",
    "rotate_watch_key": "watch_id",
    "update_watch": "expected_revision",
    "add_skill": "content_hash",
    "sync_skills": "content_hash",
    "save_agent_skill_files": "content_hash",
    "resync_agent_skills": "content_hash",
    "save_library_skill_files": "content_hash",
    # Listing names no skill and changes nothing; adding one reaches the whole library.
    "add_server_skill": "skill",
    "lead_intake_resolve": "resolution",
    "request_selfhosted_models": "preview_digest",
    # The preview hands out the revision; passing it is the confirming call.
    "request_agent_backend_switch": "expected_revision",
    "set_thread_model": "revision",
    "request_channel_pin": "preview_digest",
    "request_channel_pin_clear": "preview_digest",
    # The card itself is the point: every call asks.
    "approve_reach": "threads",
    # Nothing brings a deleted post back: every call names it, so every call asks.
    "delete_post": "message",
    # Every call names its action, so every call asks.
    "microsoft_send": "action",
    # Every call names its method; asks only with tool safety on.
    "microsoft_write": "method",
    **ROUTINE_APPROVABLE_TOOLS,
}


#: Daimon's own tools that changed name, old to new. An agent's tool list is kept by
#: the model provider and can still name the old one. `with_current_tool_names`
#: carries that entry over, so the tool stays enabled or held as its author set it.
#: Tool rules were moved by migration `0226_compute_tool_names`.
RENAMED_DAIMON_TOOLS: Final[Mapping[str, str]] = {
    f"fly_{tool}": f"compute_{tool}"
    for tool in (
        "launch_session",
        "extend_session",
        "stop_session",
        "run_bash",
        "write_file",
        "read_file",
        "list_files",
        "list_sessions",
        "get_session_status",
        "task_status",
        "task_result",
        "list_templates",
    )
}


WATCH_CONFIRMED_TOOLS: Final[frozenset[str]] = frozenset(
    {
        "create_watch",
        "resume_watch",
        "rotate_watch_key",
        "update_watch",
        "start_long_job",
        "compute_launch_session",
        "compute_extend_session",
    }
)


#: The watch tools whose card the `watch_approval` setting can skip. Editing a watch,
#: key rotation and long jobs in `WATCH_CONFIRMED_TOOLS` always ask.
WATCH_APPROVAL_TOOLS: Final[frozenset[str]] = frozenset({"create_watch", "resume_watch"})

#: The cloud computer tools whose card the `compute_approval` setting can skip.
COMPUTE_APPROVAL_TOOLS: Final[frozenset[str]] = frozenset(
    {"compute_launch_session", "compute_extend_session"}
)

#: Every confirmed tool an approval setting can let run without its card, and no other.
#: `confirmation.confirmed_tools_for_tenant` leaves a skipped one out of a turn's set.
APPROVAL_SKIPPABLE_TOOLS: Final[frozenset[str]] = WATCH_APPROVAL_TOOLS | COMPUTE_APPROVAL_TOOLS


#: Asked on every turn: the requester approves a reach over the budget (`daimon.core.outbound`).
REACH_APPROVAL_TOOLS: Final[frozenset[str]] = frozenset({"approve_reach"})

#: Asked on every turn, whatever tool safety says: a deleted post cannot be brought back.
DELETE_APPROVAL_TOOLS: Final[frozenset[str]] = frozenset({"delete_post"})


def confirmation_gated_tools() -> frozenset[str]:
    """Daimon tools that only run after a person confirms on a card (or publish)."""
    return (
        frozenset(CONFIRMED_DAIMON_TOOLS)
        | frozenset(PUBLISH_TOOLS)
        | WATCH_CONFIRMED_TOOLS
        | {"lead_intake_resolve", "set_routine_sandbox_tools"}
    )


#: Tools that move conversations to another provider, which receives them and the
#: connector data they use: a move asks on the card, a model change within one runs.
#: Each calls `provider_move_applies` (MCP `_card`), the one rule for a move.
ProviderMoveTool = Literal["request_agent_backend_switch", "set_thread_model"]
PROVIDER_MOVE_TOOLS: Final[frozenset[str]] = frozenset(get_args(ProviderMoveTool))


def backend_switch_tools(*, enabled: bool) -> frozenset[str]:
    """Project authoritative backend-selection eligibility into session controls."""
    return (
        frozenset(
            {
                "request_selfhosted_models",
                *PROVIDER_MOVE_TOOLS,
                "request_channel_pin",
                "request_channel_pin_clear",
            }
        )
        if enabled
        else frozenset()
    )


def microsoft_send_tools(*, enabled: bool, tool_safety_on: bool = False) -> frozenset[str]:
    """The Microsoft tools a session asks before, where Microsoft accounts are configured.

    Mail and invites sent as the person ask on the card, tool safety on or off.
    Changes to their files and notes (`microsoft_write`) ask only with it on,
    so deployments without tool safety, or without Microsoft accounts, keep
    the session tools they had.
    """
    if not enabled:
        return frozenset()
    return frozenset({"microsoft_send", *(("microsoft_write",) if tool_safety_on else ())})


def _always_confirmed_tools() -> frozenset[str]:
    """Every other confirmation-table entry requires review when policy is on."""
    return (
        frozenset(CONFIRMED_DAIMON_TOOLS)
        - frozenset({"lead_intake_resolve"})
        - backend_switch_tools(enabled=True)
        - microsoft_send_tools(enabled=True, tool_safety_on=True)
    )


def approval_skipped_tools(confirmed_tools: frozenset[str]) -> frozenset[str]:
    """The tools whose card an approval setting skips, as a turn's `confirmed_tools` says.

    Only a set built from the settings can skip (`confirmation.confirmed_tools_for_tenant`):
    it always holds the watch tools that no setting skips, and leaves a skipped one out.
    Any other set, such as none, the protected tools or a part, skips nothing.
    """
    if not confirmed_tools >= WATCH_CONFIRMED_TOOLS - APPROVAL_SKIPPABLE_TOOLS:
        return frozenset()
    return APPROVAL_SKIPPABLE_TOOLS - confirmed_tools


def _session_confirmed_tools(
    policy: ToolSafetyPolicy, confirmed_tools: frozenset[str], trusted_servers: frozenset[str]
) -> frozenset[str]:
    """The confirmed tools a session asks on with the policy on: all but the ones a
    setting skips. A skipped tool the operator denies still asks, so its call reaches
    the decider and is refused there (`_decide_tool_call`)."""
    servers = trusted_servers | {DAIMON_SERVER_NAME}
    skipped = {
        tool
        for tool in approval_skipped_tools(confirmed_tools)
        if not any(_listed(policy.denied, server_name=s, tool_name=tool) for s in servers)
    }
    return _always_confirmed_tools() - skipped


#: Daimon's own tools that put content behind a link whoever holds it opens.
#: A session that asks before publishing waits for the card on each, and an
#: unattended run is refused them.
PUBLISH_TOOLS: Final[frozenset[str]] = frozenset(
    {"publish_report", "create_notebook_upload_url", "create_attachment_upload_url", "publish"}
)


_PAGE_MENTION: Final = re.compile(r"<@[!&]?(\w+)>")


def page_ref_id(ref: str) -> str:
    """The id a page call names a person by: a chat mention's, else what was typed."""
    ref = ref.strip()
    mention = _PAGE_MENTION.fullmatch(ref)
    return ref if mention is None else mention.group(1)


def page_ref_is_email(ref: str) -> bool:
    """An invitation address, excluding a chat mention such as ``<@member>``."""
    return "@" in page_ref_id(ref)


@dataclass(frozen=True)
class PagePublishDecision:
    """The stored page and audience that one publish approval would cover. `readers` says who
    it opens to exactly, as `page_opens_wider` compares it: `public`, `team`, a member's
    account, or a guest's account or address after `guest `."""

    needs_card: bool
    title: str
    audience: str
    beyond_team: bool
    refusal: str | None = None
    readers: tuple[str, ...] = ("public",)


#: A page opened further between the card and the press.
PAGE_OPENS_WIDER: Final = (
    "The page would now open to more people than the card said. Nothing was published. Ask again."
)


def page_opens_wider(now: Sequence[str], said: Collection[str]) -> bool:
    """Whether a page opens to anyone the card did not name. The team names every member; a
    guest is named only as a guest, who may be a member by now."""

    def named(who: str) -> bool:
        if who in said or who in ("public", "team") or who.startswith("guest "):
            return who in said
        return "team" in said or f"guest {who}" in said

    return "public" not in said and not all(map(named, now))


#: The names a page card lists before it says how many more there are.
MAX_AUDIENCE_NAMES: Final = 20
#: The characters it keeps of each name, so a long one cannot stop the card from posting.
MAX_AUDIENCE_NAME_CHARS: Final = 60


#: A publish's arguments that are page settings of the same name.
_PAGE_FIELDS: Final = ("editors_can_share", "data", "events", "ask", "data_scale")


def _typed_refs(refs: object) -> list[str] | None:
    """The people a call lists, as typed; None where it lists none."""
    if not isinstance(refs, list):
        return None
    return [ref for ref in cast(list[object], refs) if isinstance(ref, str)]


def _name_list(names: Sequence[str]) -> str:
    more = len(names) - MAX_AUDIENCE_NAMES
    shown = ", ".join(
        name if len(name) <= MAX_AUDIENCE_NAME_CHARS else f"{name[: MAX_AUDIENCE_NAME_CHARS - 1]}…"
        for name in names[:MAX_AUDIENCE_NAMES]
    )
    return f"{shown} and {more} more" if more > 0 else shown


async def page_publish_decision(
    db: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    policy: TenantAccessPolicy,
    subject: Subject,
    agent: AgentRef,
    origin: Place,
    hold: TurnHold | None,
    account_id: uuid.UUID | None,
    chat_admin: bool,
    own_dm: bool,
    slug: str,
    args: Mapping[str, object],
) -> PagePublishDecision:
    """One rule for a chat turn publishing a page, with its stored audience.

    A guest who can already open the page, as reader, editor or owner, counts: they get
    the new version. An unreadable page is treated as public. An unresolved agent must ask.
    `account_id` is the requester's, as the turn knows it, and `chat_admin` their admin
    standing in chat. Where the page tools would not answer them, the card keeps the stored
    title and names off, and shows whom they name as they typed it. What the page tools would
    refuse them is refused here, in the same words (`artifact_pages.tool_refusal`); `own_dm`
    is whether the turn is in their own DM. `args` are the call's, as the model sent them.
    A tool or room rule can still add a card independently of this decision.
    """
    from daimon.core.artifact_pages import access as page_access
    from daimon.core.artifact_pages.standing import visitor_accounts
    from daimon.core.authz import Action, authorize
    from daimon.core.mcp_hold import held_tool_refusal
    from daimon.core.stores import artifact_pages, identity, tenants, web_people

    try:
        # A savepoint: the reads below still work after this one failed.
        async with db.begin_nested():
            existing = await artifact_pages.get_by_slug(db, tenant_id=tenant_id, slug=slug)
        current_access = existing.access if existing is not None else None
    except Exception:
        existing = None
        current_access = "unknown"
    typed_title, typed_access = args.get("title"), args.get("access")
    title = (typed_title or None) if isinstance(typed_title, str) else None
    access = typed_access if isinstance(typed_access, str) else None
    final_access = access or current_access or "workspace"
    listed, listed_editors = (_typed_refs(args.get(key)) for key in ("people", "editors"))
    # Everyone named on the page after this call; None where no account is known.
    named: list[tuple[uuid.UUID | None, str]] = []
    # The page tools' own rule; a client's or a held turn reaches none of them.
    if account_id is None or subject.client or hold is not None:
        closed_to_requester = True
    elif existing is not None:
        closed_to_requester = (
            await artifact_pages.tool_role(
                db, existing, account_id, chat_admin=chat_admin, own_dm=own_dm
            )
            == "none"
        )
    else:
        closed_to_requester = (
            await artifact_pages.tool_standing(
                db, tenant_id=tenant_id, account_id=account_id, chat_admin=chat_admin
            )
            is None
        )
    if existing is not None:
        stored = (
            existing.owner_account_id,
            *(existing.editors if listed_editors is None else ()),
            *(existing.people if listed is None else ()),
        )
        known = await web_people.get_people_for_accounts(
            db, tenant_id=tenant_id, account_ids=stored
        )
        named.extend(
            (account, known[account].display_name if account in known else "Named reader")
            for account in dict.fromkeys(stored)
        )
    on_page = len(named)
    # A chat id names a member on the workspace's own platform, from the web app too.
    tenant = await tenants.get_tenant(db, tenant_id)
    platform = tenant.platform if tenant is not None else None
    invited: dict[str, uuid.UUID] = {}
    for ref in (*(listed or ()), *(listed_editors or ())):
        bare = page_ref_id(ref)
        if page_ref_is_email(ref):
            named.append((None, bare))
            known_email = await web_people.get_person_by_email(db, tenant_id=tenant_id, email=bare)
            if known_email is not None:
                invited[bare] = known_email.account_id
            continue
        person = None
        with suppress(ValueError):
            person = await web_people.get_person(db, tenant_id=tenant_id, person_id=uuid.UUID(bare))
        if person is None and platform is not None:
            person = await web_people.get_person_for_platform_user(
                db, tenant_id=tenant_id, platform=platform, platform_user_id=bare
            )
        if person is not None:
            named.append((person.account_id, bare if closed_to_requester else person.display_name))
            continue
        principal = (
            await identity.find_platform_principal(
                db, tenant_id=tenant_id, platform=platform, external_id=bare
            )
            if platform is not None
            else None
        )
        named.append((principal.account_id if principal is not None else None, bare))
    account_ids = {account for account, _ in named if account is not None}
    try:
        async with db.begin_nested():
            visitors = await visitor_accounts(db, tenant_id=tenant_id, account_ids=account_ids)
    except Exception:
        visitors = account_ids

    def is_guest(account: uuid.UUID | None) -> bool:
        return account is None or account in visitors

    guests = [name for account, name in named if is_guest(account)]
    beyond = page_publish_needs_card(
        access=access, current_access=current_access, people=listed
    ) or bool(guests)
    owner = existing.owner_account_id if existing is not None else None
    # Guests first: they are why the card asks.
    shown = named[on_page:] if closed_to_requester else named
    readers = [name for account, name in shown if is_guest(account)]
    if final_access in {"public", "unknown"}:
        audience = "Anyone with the link"
    else:
        if final_access == "people":
            readers += [n for account, n in shown if not is_guest(account) and account != owner]
        else:
            readers.insert(0, "Everyone on the team")
        if closed_to_requester and existing is not None:
            readers.append("People already on the page")
        audience = _name_list(readers) or "Named readers"
    if final_access in {"public", "unknown"}:
        reach = {"public"}
    else:
        reach = {
            f"guest {account or name.lower()}" if is_guest(account) else str(account)
            for account, name in named
            if account != owner or is_guest(account)
        }
        if final_access != "people":
            reach.add("team")
    decision = authorize(
        policy, subject=subject, action=Action.PUBLISH, agent=agent, origin=origin, hold=hold
    )
    refusal = (
        "The page's publishing permission could not be checked. Nothing was published."
        if beyond and decision.reason not in (None, "needs_approval") and agent.resolved
        else None
    )
    if hold is not None:
        refusal = held_tool_refusal("artifact_publish")
    elif refusal is None and subject.client:
        refusal = page_access.MEMBERS_ONLY
    elif refusal is None and current_access != "unknown" and account_id is not None:
        # Someone the call names whom nobody here is yet: a new reader or editor all the same.
        typed = [account or invited.get(name) or uuid.uuid4() for account, name in named[on_page:]]
        readers_typed = len(listed or ())
        fields = {
            **{k: args.get(k) for k in _PAGE_FIELDS},
            "collection_rules": args.get("rules"),
            "access": access,
            "people": None if listed is None else typed[:readers_typed],
            "editors": None if listed_editors is None else typed[readers_typed:],
        }
        days = args.get("expires_in_days")
        # A call the tool's own schema refuses says so there.
        with suppress(ValidationError):
            refusal = await artifact_pages.tool_refusal(
                db,
                existing,
                fields,
                tenant_id=tenant_id,
                slug=slug,
                account_id=account_id,
                chat_admin=chat_admin,
                own_dm=own_dm,
                days=days if isinstance(days, int) else None,
                title=title,
                upload=args.get("upload") is not None,
                new_link=args.get("new_link") is True,
                by_email=any(map(page_ref_is_email, listed or ())),
                now=datetime.now(UTC),
            )
    return PagePublishDecision(
        needs_card=beyond and (not agent.resolved or decision.reason == "needs_approval"),
        title=title
        or (existing.title if existing is not None and not closed_to_requester else slug),
        audience=audience,
        beyond_team=beyond,
        refusal=refusal,
        readers=tuple(sorted(reach)),
    )


def page_publish_needs_card(
    *, access: str | None, current_access: str | None, people: object
) -> bool:
    """Whether a page publish opens it beyond the team.

    `current_access="unknown"` means the stored page could not be read. An absent
    page defaults to team access. A public page stays public on a new version,
    settings edit or new link unless the call explicitly closes its access.
    """
    final_access = access or current_access or "workspace"
    return final_access in {"public", "unknown"} or any(
        map(page_ref_is_email, _typed_refs(people) or ())
    )


#: Daimon's tools a session can hold on `always_ask` by their own name.
APPROVAL_TOOLS: Final[frozenset[str]] = frozenset(
    {*CONFIRMED_DAIMON_TOOLS, *PUBLISH_TOOLS, "artifact_publish", "set_routine_sandbox_tools"}
)

# Permission changes cannot be delegated by switching off write confirmation.
# These names are protected even on unrecognised hosts or unrelated servers.
PERMISSION_SETTER_TOOLS: Final[frozenset[str]] = frozenset(
    {
        "share_connection",
        "change_connection",
        "add_connection",
        "set_connection_key",
        "pick_message_admins",
        "share_agent",
        "unshare_agent",
        "unshare_connection",
        "remove_connection",
        "update_agent",
        "request_agent_key",
        "remove_agent_key",
        "create_routine",
        "update_routine",
        "set_display_identity",
        "set_setup_target",
        "set_approval_gate",
        "set_channel_rule",
        "set_agent_rule",
        "set_agent_tool_rule",
        "clear_agent_tool_rule",
        "set_channel_agent_tool_rule",
        "clear_channel_agent_tool_rule",
        "set_routine_sandbox_tools",
        "set_channel_environment",
        "clear_channel_environment",
        "set_channel_skills",
        "add_channel_skill",
        "remove_channel_skill",
        "set_channel_budget",
        "clear_channel_budget",
        "set_agent_backend",
        "set_agent_default",
        "clear_agent_default",
        "change_setting",
        "grant_admin",
        "revoke_admin",
        "set_access_policy",
        "clear_access_policy",
    }
)


def gate_protected_tool(tool_name: str) -> bool:
    """Names that never receive automatic authority from a gate override.

    Endpoint identity is additional protection, not proof that another host
    serves a third party. The proxy is protected so it cannot wrap a setter.
    """
    return (
        tool_name in CONFIRMED_DAIMON_TOOLS
        or tool_name in PUBLISH_TOOLS
        or tool_name in PERMISSION_SETTER_TOOLS
        or tool_name == PROXY_TOOL_NAME
        or (
            tool_name.startswith(("set_", "clear_", "grant_", "revoke_", "configure_"))
            and any(
                part in tool_name
                for part in ("permission", "approval", "policy", "rule", "admin", "gate")
            )
        )
    )


# Leading verbs that name a read. Deliberately short: a verb that is sometimes
# a write ("run_", "sync_", "export_", and "query_", which on a SQL server can
# be anything) stays out, so it falls to the fail-closed `write` default.
_READ_VERBS: Final[tuple[str, ...]] = (
    "get",
    "list",
    "search",
    "read",
    "fetch",
    "find",
    "describe",
    "view",
    "show",
    "count",
    "lookup",
    "retrieve",
    "check",
    "preview",
    "download",
    # A noun, but in a tool name it usually names a report to read
    # ("eap/eap_briefing"). A heuristic like every word here: a briefing tool
    # that also sends or publishes says so ("send_briefing", "briefing_publish")
    # and stays a write through `_WRITE_WORDS`.
    "briefing",
)

# Whole tool names that read although the verb comes last. GitHub's MCP server
# names its read tools "<object>_read" and picks the action in a `method`
# argument (get, get_diff, list ...); each carries `readOnlyHint: true` in the
# server's tool snapshots. A trailing "read" is not a rule: the same server's
# "mark_all_notifications_read" writes. So this is an exact list, not a suffix.
_READ_TOOL_NAMES: Final[frozenset[str]] = frozenset(
    {
        "issue_read",
        "pull_request_read",
    }
)

# Verbs that read only when the name also says what comes back. A bare "ask"
# is an action (daimon's own agent_chat `ask` starts a turn in another agent),
# and "verify_email" can send a code, so these two fail closed unless the name
# is a question-and-answer shape: "ask_wiki_question" (DeepWiki),
# "eap_verify_answer". The match is still only a name heuristic; a server that
# misnames a write is caught by an operator `effects` pin, not by this list.
_QUESTION_VERBS: Final[Mapping[str, frozenset[str]]] = {
    "ask": frozenset({"question"}),
    "verify": frozenset({"answer"}),
}

# Words that make a name a write wherever they appear: a write verb anywhere
# ("get_or_create", "fetch_and_delete", "list_delete") or a conjunction that
# chains a second action onto a read ("search_and_replace").
_WRITE_WORDS: Final[frozenset[str]] = frozenset(
    {
        "add",
        "append",
        "approve",
        "archive",
        "assign",
        "cancel",
        "clear",
        "close",
        "create",
        "delete",
        "destroy",
        "drop",
        "edit",
        "grant",
        "insert",
        "invite",
        "kill",
        "merge",
        "modify",
        "move",
        "patch",
        "post",
        "publish",
        "purge",
        "put",
        "remove",
        "rename",
        "replace",
        "reset",
        "revoke",
        "send",
        "set",
        "share",
        "update",
        "upload",
        "upsert",
        "write",
        # Chaining words: a read that goes on to do something else.
        "and",
        "or",
        "then",
    }
)

# Prefix words that are themselves actions, so a read verb after them is the
# object of the action, not the tool's verb ("run_query", "call_get_page").
_ACTION_PREFIXES: Final[frozenset[str]] = frozenset(
    {
        "apply",
        "call",
        "do",
        "exec",
        "execute",
        "export",
        "import",
        "invoke",
        "perform",
        "run",
        "submit",
        "sync",
        "trigger",
    }
)

_WORD_SPLIT: Final[re.Pattern[str]] = re.compile(r"[^a-z0-9]+")
_CAMEL_BOUNDARY: Final[re.Pattern[str]] = re.compile(r"(?<=[a-z0-9])(?=[A-Z])")


class ToolAnnotations(BaseModel):
    """The MCP tool hints this module reads, when a caller has them.

    MA does not forward a third-party server's annotations to daimon, so the
    approval deciders read them from the server's own `tools/list`
    (`daimon.core.mcp_tool_annotations`), only for a server listed in
    `ToolSafetyPolicy.trusted_annotations`. For any other server, or when that
    read fails, or the tool carries no hints, these are absent and the name
    decides.
    """

    model_config = ConfigDict(frozen=True)

    read_only_hint: bool | None = None
    destructive_hint: bool | None = None


@dataclass(frozen=True)
class SessionAnnotationLookup:
    """A session's annotation lookup, with the attached servers it answers for.

    `daimon.core.mcp_tool_annotations.mcp_annotation_lookup` builds it: `servers` are
    the attached names the operator's list `trusted` covers for this session, where a
    server attached at the deployment's identity relay counts by the relay entry its URL
    names and any other by its attached name. A decider asks it only about `servers`
    (`annotation_use`), and reads no hints from anything that is not one of these.

    `entries` names that relay entry for each server trusted through one. Pins and
    denials are matched by the attached name everywhere; one keyed by the entry's name
    only stops that tool's read-only hint from counting (`annotation_use`).

    `unlisted` answers, for an attached server the operator listed that this session
    does not read, whether the read made before trust went by relay entry could have got
    its list (`mcp_annotation_lookup` states the rule): then its tools are writes; if it
    could not, they are judged by name, as they always were. `read` applies the same
    rule itself when a reader other than that old one gives it no hint for a tool.
    """

    servers: frozenset[str]
    trusted: frozenset[str]
    read: Callable[[ToolCall], Awaitable[ToolAnnotations | None]] = field(repr=False)
    entries: Mapping[str, str] = field(default_factory=dict[str, str])
    unlisted: Callable[[str], Awaitable[bool]] | None = field(default=None, repr=False)

    async def __call__(self, call: ToolCall) -> ToolAnnotations | None:
        return await self.read(call)

    async def could_have_read(self, server_name: str) -> bool:
        """Whether, before trust went by relay entry, a hint could have been read from
        the listed server attached as `server_name`; True when that cannot be told."""
        if self.unlisted is None:
            return True
        try:
            return await self.unlisted(server_name)
        except Exception:  # boundary: what cannot be told is "it could"
            return True

    @classmethod
    def by_attached_name(
        cls,
        trusted: Iterable[str],
        read: Callable[[ToolCall], Awaitable[ToolAnnotations | None]],
    ) -> SessionAnnotationLookup:
        """A lookup that answers for the attached names `trusted`, with no relay in the
        picture. For tests and for a caller that has itself decided which attached
        servers count; production lookups come from `mcp_annotation_lookup`, which knows
        the deployment's relay entries."""
        names = frozenset(trusted)
        return cls(servers=names, trusted=names, read=read)


class ToolSafetyPolicy(BaseModel):
    """What the operator decided about attached tools.

    Keys name a server (`linear`) or one tool on it (`linear/create_issue`);
    a tool key is more specific than its server key and wins.
    """

    model_config = ConfigDict(frozen=True, extra="forbid")

    enabled: bool = Field(
        default=False,
        description=(
            "Deprecated: use DAIMON_FEATURES__TOOL_SAFETY. "
            "Classify attached (third-party) MCP tools as read or write and gate the writes: "
            "a write in chat waits for the requester to press Approve on a confirmation card, "
            "and a write in a routine or other unattended run is refused unless listed in "
            "unattended_writes. A new session gets it when created; an existing chat session "
            "gets it at its next bind, and an unattended turn (agent chat, daimon run, a "
            "routine, a checkpoint) sets it on the session before each send. Off lets "
            "ordinary third-party calls run, but Daimon's card-only actions still ask "
            "(lead resolution, a backend switch and Microsoft mail and invites; file changes only "
            "with it on)."
        ),
    )
    agent_rules: bool = Field(
        default=False,
        exclude_if=lambda value: not value,
        description=(
            "Apply workspace-admin tool rules for individual agents and MCP tools: third-party "
            "tools, and Daimon's own daimon-mcp/<tool> (ask and deny). "
            "Off by default; stored rules remain editable but inactive until enabled, "
            "except for a connection's tools, whose ask and deny rules always count."
        ),
    )
    effects: dict[str, ToolEffect] = Field(
        default_factory=dict,
        description=(
            'Override the read/write class, e.g. {"linear/get_team": "read", "notion": '
            '"write"}. Keys are a server name or server/tool. Unlisted tools are classified '
            "from the server's own MCP annotations when the server is listed in "
            "trusted_annotations and sends them (readOnlyHint true is a read unless "
            "destructiveHint is also true), otherwise from their name: a plain get_, list_, "
            "search_ ... is a read; a compound name (get_or_create, search_and_replace, "
            "run_query) and anything unknown is a write."
        ),
    )
    trusted_annotations: tuple[str, ...] = Field(
        default=(),
        exclude_if=lambda value: not value,
        description=(
            'MCP server names whose own tool annotations count, e.g. ["bridge"]. For a listed '
            "server Daimon lists its tools once per turn and runs a tool marked readOnlyHint "
            "true (without destructiveHint true) as a read, and one marked destructiveHint "
            "true or readOnlyHint false as a write; each such auto-allow is logged. An "
            "effects pin or a denied entry still wins. An unlisted server's annotations are "
            "never read, so its tools are classified by name. Empty (the default) reads none. "
            "A server attached at Daimon's own identity relay counts when the list names its "
            "entry in DAIMON_MCP_IDENTITY__SERVERS, the name its URL ends with, whatever name "
            "an agent attached it under, where that entry allows the workspace and agent; a "
            "listed name attached at the relay URL of an entry that is not listed does not "
            "count. Effects and denied entries are matched by the attached name; one keyed by "
            "such a server's entry name only stops that tool's read-only annotation from "
            "counting. "
            "Relay entries are listed in chat turns, wakes, routines, workflow agent "
            "steps and agent chat, a signed one through the relay as the turn itself and only "
            "on Managed Agents sessions; daimon run, checkpoints and long jobs list none. A "
            "signed entry's list fails past 3 seconds. A direct server, or an entry attached "
            "under its own name, whose list fails or names no annotation for a tool leaves "
            "the name to decide. "
            "An entry's name counts only through that entry's relay URL: a server attached "
            "anywhere else under it is not listed, nor is any server under it where "
            "DAIMON_MCP__PUBLIC_URL is unset. Where a listed name's annotations are not read "
            "for such a reason, a signed entry has no session credential, or an entry attached "
            "under another listed name gives no annotation for a tool, or one that a pin or "
            "denied entry under the entry's name sets aside, the tool without an "
            "effects pin is a write if the server's list could be read by that name before: "
            "at any URL that is not this deployment's relay, or at a relay URL the agent has "
            "a stored credential for. Otherwise it is classified by name. So the only tool "
            "that runs where it asked before is one a listed, allowed relay entry marks "
            "read-only, with no effects pin or denied entry for it under either name. "
            "Any other server counts by the name it is attached under, across every agent in "
            "the deployment: any agent that attaches a server under a listed name has its hints "
            "counted, so list only names you control. Agent rules always use the attached "
            "name. Names are matched exactly; there is no '*' wildcard."
        ),
    )
    denied: tuple[str, ...] = Field(
        default=(),
        description=(
            'Servers or server/tool pairs that are always refused, e.g. ["hubspot/delete_deal"]. '
            "One of Daimon's own tools is daimon-mcp/<tool>: it is refused for every caller, "
            "an operator token included, with tool safety on or off, and a call a person "
            "already approved on a card does not run. Another server's entry needs tool "
            "safety on."
        ),
    )
    unattended_writes: tuple[str, ...] = Field(
        default=(),
        description=(
            "Servers or server/tool pairs whose writes may run in routines and other "
            'unattended runs, e.g. ["linear/create_issue"]. "*" allows every write there. '
            "Daimon's own add_skill never confirms unattended."
        ),
    )
    confirmation_timeout_s: int = Field(
        default=600,
        ge=30,
        le=86400,
        description=(
            "How long an approval card waits for the requester's Approve or Deny, in "
            "seconds (up to 24 hours), before it expires and the call is refused. A card "
            "never outlives its turn: it shows and keeps the earlier of this and the "
            "turn's own deadline. Production keeps the 10-minute default; staging can set "
            "it short (60-90) so a precheck or load test does not hold a turn for ten "
            "minutes."
        ),
    )


OPEN_TOOL_SAFETY: Final[ToolSafetyPolicy] = ToolSafetyPolicy()


class CompanyServer(BaseModel):
    """A company data server that a workspace has a signed connection to, as it is declared."""

    model_config = ConfigDict(frozen=True)

    #: What the workspace's agents call it; none where it is not served here now.
    names: frozenset[str]
    #: The same for one agent that had servers of its own, by its key: a name of this server may
    #: be another's there.
    called: dict[str, frozenset[str]] = Field(default_factory=dict[str, frozenset[str]])
    #: Its tools for everyone, maybe none.
    tools: frozenset[str]
    #: The tools only a contained step may use, and what one may do with each.
    steps: dict[str, Literal["read", "write", "unusable"]]


class DeclaredPolicy(ToolSafetyPolicy):
    """The operator's policy with each company data server's tools read as declared."""

    #: What a workflow's step may do with each `server/tool`: read it, write it (an agent step
    #: only, as its publisher approved), or not use it at all.
    data_tools: dict[str, Literal["read", "write", "unusable"]] = Field(
        default_factory=dict[str, Literal["read", "write", "unusable"]], exclude=True
    )
    #: The workspace's own company data servers, by the name each connection is signed under. A
    #: workspace without that connection has none, whatever its servers are called.
    company: dict[str, CompanyServer] = Field(
        default_factory=dict[str, CompanyServer], exclude=True
    )


def is_daimon_server(server_name: str) -> bool:
    """Daimon's own server or its in-process actions: neither is a connection."""
    return server_name in (DAIMON_SERVER_NAME, DAIMON_ACTIONS_SERVER)


def get_mcp_server_name_rejection(server_name: str) -> str | None:
    """Return the rejection reason when ``server_name`` holds ``/`` or is the name reserved
    for Daimon actions, else None.

    Tool keys are ``server/tool``, so a server named ``linear/bridge`` would
    stand for tools on ``linear``: its rules, operator keys and unattended
    allowlists could reach the wrong server. Pure; the caller surfaces it.
    """
    if server_name == DAIMON_ACTIONS_SERVER:
        return (
            f"'{DAIMON_ACTIONS_SERVER}' is reserved for Daimon's own workflow actions. "
            "Pick a different server name."
        )
    if SERVER_SEPARATOR in server_name:
        return (
            f"Connection names cannot contain '{SERVER_SEPARATOR}' ('{server_name}'): it "
            "separates a server from a tool in tool keys. Pick a different server name."
        )
    return None


class ToolCall(BaseModel):
    """One blocked tool call, as the driver sees it on a `requires_action` idle.

    `server_name` is `None` for sandbox and custom tools, which carry no MCP
    server.
    """

    model_config = ConfigDict(frozen=True)

    tool_use_id: str
    server_name: str | None
    tool_name: str
    input: dict[str, object] = Field(default_factory=dict)
    permission: Literal["allow", "ask", "deny"] | None = None

    @property
    def key(self) -> str:
        """`server/tool`, the form operator keys use."""
        return f"{self.server_name}/{self.tool_name}"

    @property
    def label(self) -> str:
        """`key` for a message, or the bare tool name where the tool has no server."""
        return self.tool_name if self.server_name is None else self.key


class ToolVerdict(BaseModel):
    model_config = ConfigDict(frozen=True)

    outcome: Literal["allow", "ask", "deny"]
    effect: ToolEffect
    reason: VerdictReason
    #: A rule could not be read, so the call is refused or asked about, whatever the rule says.
    unread: bool = False


def _keyed(keys: dict[str, ToolEffect], *, server_name: str, tool_name: str) -> ToolEffect | None:
    tool_key = f"{server_name}/{tool_name}"
    if tool_key in keys:
        return keys[tool_key]
    return keys.get(server_name)


def _listed(keys: tuple[str, ...], *, server_name: str, tool_name: str) -> bool:
    return f"{server_name}/{tool_name}" in keys or server_name in keys


def unattended_write_listed(policy: ToolSafetyPolicy, *, server_name: str, tool_name: str) -> bool:
    """Whether the operator lists the tool, its server or `*` among the writes that may run
    where nobody watches."""
    keys = policy.unattended_writes
    return ANY_KEY in keys or _listed(keys, server_name=server_name, tool_name=tool_name)


def operator_denied_key(
    policy: ToolSafetyPolicy,
    *,
    server_name: str,
    tool_name: str,
    arguments: Mapping[str, object] | None = None,
    own: bool = False,
) -> str | None:
    """The key the operator's deny list (`denied`) refuses this call under, or `None`.

    The one reading of the list for a call about to run: the decider, Daimon's own
    server and an approved card's run all ask here. With `own` (one of Daimon's tools)
    a deny on an older tool refuses the newer tool's call that stands for it, as an
    agent rule does. It does not read `enabled`: a caller that enforces the list with
    tool safety off (Daimon's own tools, always) asks here all the same.
    """
    olds = sorted(candidate_old_names(tool_name, arguments)) if own else []
    for name in (tool_name, *olds):
        if _listed(policy.denied, server_name=server_name, tool_name=name):
            return f"{server_name}/{name}"
    return None


#: Audit reason for a call the operator's deny list refused at Daimon's own server.
OPERATOR_DENIAL_REASON: Final = "operator_tool_deny"


def operator_refusal(key: str) -> str:
    """What the model is told when the operator's deny list refuses `key`."""
    from daimon.core.tool_titles import refusal_tool_name

    return f"Refused: an admin does not allow {refusal_tool_name(key)}. Do not retry it."


def _name_says_read(tool_name: str) -> bool:
    """True only for a name that plainly reads: its leading verb is a read
    verb, and nothing else in it writes or chains another action.

    The leading verb is the first word, or the second after a prefix that is
    not itself an action (a server prefixing its own name, "notion_get_page").
    Everything else — compound names, action prefixes, unknown verbs — is a
    write.
    """
    spaced = _CAMEL_BOUNDARY.sub("_", tool_name).lower()
    words = [word for word in _WORD_SPLIT.split(spaced) if word]
    if not words or any(word in _WRITE_WORDS for word in words):
        return False
    if words[0] in _ACTION_PREFIXES:
        return False
    if "_".join(words) in _READ_TOOL_NAMES:
        return True
    for slot in (0, 1)[: len(words)]:
        verb = words[slot]
        if verb in _READ_VERBS:
            return True
        objects = _QUESTION_VERBS.get(verb)
        if objects is not None:
            return any(word in objects for word in words[slot + 1 :])
    return False


def classify_tool(
    policy: ToolSafetyPolicy,
    *,
    server_name: str,
    tool_name: str,
    annotations: ToolAnnotations | None = None,
) -> ToolEffect:
    """Return whether `server_name`'s `tool_name` reads or writes.

    Order: operator override (tool key, then server key); the effect `ACTION_STEP_TOOLS`
    lists for one of Daimon's own tools; `destructive_hint`
    true is a write even beside `read_only_hint` true; `read_only_hint` (an
    explicit False is a write whatever the name says); a plainly-read name
    (`_name_says_read`); otherwise `write`. So `destructive_hint=True` or
    `read_only_hint=False` makes a write, only `read_only_hint=True` without a
    destructive hint makes a read, and a missing hint leaves the name to decide.
    """
    if server_name == DAIMON_ACTIONS_SERVER:
        # A Daimon action says what it does; one Daimon does not know writes.
        action = daimon_action(server_name, tool_name)
        return action.effect if action is not None else "write"
    override = _keyed(policy.effects, server_name=server_name, tool_name=tool_name)
    if override is not None:
        return override
    if server_name == DAIMON_SERVER_NAME and tool_name in ACTION_STEP_TOOLS:
        return ACTION_STEP_TOOLS[tool_name]
    if annotations is not None:
        if annotations.destructive_hint is True or annotations.read_only_hint is False:
            return "write"
        if annotations.read_only_hint is True:
            return "read"
    return "read" if _name_says_read(tool_name) else "write"


def _gated(server_name: str | None, trusted_servers: frozenset[str]) -> bool:
    return server_name is not None and server_name not in trusted_servers


AnnotationUse = Literal["none", "read", "tighten", "withheld", "unread"]


def annotation_use(
    policy: ToolSafetyPolicy,
    call: ToolCall,
    *,
    trusted_servers: frozenset[str] = frozenset(),
    lookup: SessionAnnotationLookup | None,
) -> AnnotationUse:
    """What `call`'s own annotations may do to its verdict.

    `none`: they cannot matter. The policy is off, the server is not gated, an operator
    `effects` override or `denied` entry under the attached name decides it, or nobody
    trusts the server.

    `read`: the server is trusted and nothing pins the tool, so its hint decides. Which
    server is trusted is the session `lookup`'s answer, made from this policy's own list
    (`mcp_tool_annotations.annotation_source`: a relay server by the entry its URL
    names, any other by its attached name).

    `tighten`: the server is trusted through a relay entry, and a pin or a denial is
    keyed by that entry's name. Pins and denials are matched by the attached name alone
    (`classify_tool`, `decide_tool_call`), so that key classifies nothing; it only stops
    a read-only hint from counting. A hint that says the tool writes still does. A hint
    set aside this way leaves a server listed by its attached name to the `unread` rule.

    `withheld`: the operator's list names this attached server and there is no session
    lookup made from that list to say more. A hint could have said the tool writes, and
    none is read, so the tool is a write unless a pin says otherwise.

    `unread`: the operator's list names this attached server and the session does not
    read it: a relay entry's name attached elsewhere, an entry this path cannot list, no
    relay context. The caller asks the lookup whether a hint could ever have been read
    from it (`SessionAnnotationLookup.could_have_read`): then the tool is a write, as
    for `withheld`; if not, the name decides as it always did. Taking a hint's trust
    away never lets a tool run that the hint would have held back.

    Mirrors the guards in `decide_tool_call` before its `classify_tool` call
    (`policy.enabled`, a server, `_gated`) and the override check at the top of
    `classify_tool`; a change to either must change this too.
    """
    name = call.server_name
    if (
        not policy.enabled
        or name is None
        or not _gated(name, trusted_servers)
        or _keyed(policy.effects, server_name=name, tool_name=call.tool_name) is not None
        or _listed(policy.denied, server_name=name, tool_name=call.tool_name)
    ):
        return "none"
    if lookup is None or lookup.trusted != frozenset(policy.trusted_annotations):
        return "withheld" if name in policy.trusted_annotations else "none"
    if name not in lookup.servers:
        return "unread" if name in policy.trusted_annotations else "none"
    entry = lookup.entries.get(name)
    if entry is not None and (
        _keyed(policy.effects, server_name=entry, tool_name=call.tool_name) is not None
        or _listed(policy.denied, server_name=entry, tool_name=call.tool_name)
    ):
        return "tighten"
    return "read"


#: What a tool is taken for when a hint that might have called it a write was not read.
WITHHELD_ANNOTATIONS: Final = ToolAnnotations(read_only_hint=False)


def _takes_yes_back(call: ToolCall) -> bool:
    """Whether a person ends their own yes to a connection, which asks nothing."""
    return call.tool_name == "use_my_connections" and call.input.get("stop") is True


def _confirmed_daimon_write(
    call: ToolCall,
    *,
    trusted_servers: frozenset[str],
    confirmed_tools: frozenset[str] = frozenset(),
) -> bool:
    field = (
        CONFIRMED_DAIMON_TOOLS.get(call.tool_name)
        if call.tool_name in _always_confirmed_tools() or call.tool_name in confirmed_tools
        else None
    )
    # Keep the reserved-name unattended refusal even without a binding. Aliases
    # require endpoint identity; the name alone never grants an exemption.
    return (
        (call.server_name == DAIMON_SERVER_NAME or call.server_name in trusted_servers)
        and field is not None
        and call.input.get(field) is not None
        and not _takes_yes_back(call)
    )


def is_publish_call(call: ToolCall, trusted_servers: frozenset[str]) -> bool:
    """`call` publishes through daimon's own server (`PUBLISH_TOOLS`)."""
    return call.server_name in trusted_servers and call.tool_name in PUBLISH_TOOLS


def proxy_refusal(name: str) -> str | None:
    """Why `call_tool` may not carry `name`, or `None` when it may.

    The tools that wait for a person's Approve are listed under their own name
    so Managed Agents pauses on the name it sees; through the proxy the pause
    would be on `call_tool`, and a card there would approve nothing. The MCP
    server refuses them with this text, and so does the driver. The text is true
    whether the tool is listed or a feature, a hold or the workspace hid it, so it
    names none of those and says nothing of the workspace's settings.
    """
    if name not in APPROVAL_TOOLS:
        return None
    return (
        f"{name} can't run through call_tool. If it is listed under its own name, call it "
        "directly; if it is not listed, it is not available here. Nothing was done."
    )


def unwrap_daimon_call(call: ToolCall, trusted_servers: frozenset[str]) -> ToolCall:
    """The tool a daimon `call_tool` proxy call runs, as a call of its own.

    Managed Agents pauses and reports the proxy by its own name; the rule key,
    the operator keys and the card are about the tool inside. A call on any
    other server, a direct daimon call, or a proxy call whose `name` is not a
    plain tool name comes back unchanged (the last is then looked up, and
    refused or allowed, as `call_tool` itself).
    """
    if call.server_name not in trusted_servers or call.tool_name != PROXY_TOOL_NAME:
        return call
    inner = call.input.get("name")
    if (
        not isinstance(inner, str)
        or not inner
        or "/" in inner
        or inner in {PROXY_TOOL_NAME, SEARCH_TOOL_NAME}
    ):
        return call
    arguments = call.input.get("arguments")
    forwarded = cast("dict[str, object]", arguments) if isinstance(arguments, dict) else {}
    return call.model_copy(update={"tool_name": inner, "input": dict(forwarded)})


def daimon_endpoint(public_url: str | None) -> dict[str, str]:
    """The deployment's own endpoint under the reserved name, for rule lookups.

    The session talks to this address whatever URL the agent's `daimon-mcp`
    entry names (`heal_reserved_server`), so a rule bound to it is about the
    server that really ran. Empty without a `public_url`.
    """
    return {DAIMON_SERVER_NAME: public_url} if public_url else {}


def trusted_servers_for(
    public_url: str | None, server_urls: Mapping[str, str] | None = None
) -> frozenset[str]:
    """Own-server identities in the effective session endpoint bindings.

    The reserved name is healed before session creation. Legacy aliases of
    the same endpoint must retain every fixed Daimon confirmation as well.
    This exclusion comparison never grants credentials to an alias.
    """
    if not public_url:
        return frozenset()
    return frozenset({DAIMON_SERVER_NAME}) | frozenset(
        name for name, url in (server_urls or {}).items() if same_mcp_endpoint(url, public_url)
    )


def heal_reserved_server(
    policy: ToolSafetyPolicy,
    servers: Sequence[Mapping[str, Any]],
    *,
    public_url: str | None,
    confirmed_tools: frozenset[str] = frozenset(),
) -> list[dict[str, Any]] | None:
    """`servers` with a foreign-URL `daimon-mcp` entry re-pointed, or `None`.

    Only while the policy is on and a `public_url` exists (the exemption in
    `trusted_servers_for` depends on it). A `daimon-mcp` entry naming another
    URL is the reserved name worn by a server daimon does not run; the session
    gets the real endpoint under that name instead, so the exemption can never
    cover a third party.
    """
    if (not policy.enabled and not confirmed_tools) or not public_url:
        return None
    canonical = public_url.rstrip("/")
    changed = False
    out: list[dict[str, Any]] = []
    for server in servers:
        entry = dict(server)
        url = entry.get("url")
        if (
            entry.get("name") == DAIMON_SERVER_NAME
            and (url.rstrip("/") if isinstance(url, str) else None) != canonical
            and not (isinstance(url, str) and is_session_mcp_url(url, public_url))
        ):
            entry["url"] = public_url
            changed = True
        out.append(entry)
    return out if changed else None


def decide_tool_call(
    policy: ToolSafetyPolicy,
    call: ToolCall,
    *,
    attended: bool,
    trusted_servers: frozenset[str] = frozenset(),
    annotations: ToolAnnotations | None = None,
    confirmed_tools: frozenset[str] = frozenset(),
    agent_rule: ResolvedAgentToolRule | None = None,
    owner_tools: frozenset[str] = frozenset(),
    routine_approved: bool = False,
) -> ToolVerdict:
    """Provider permission can tighten a host verdict, never grant consent."""
    verdict = _decide_tool_call(
        policy,
        call,
        attended=attended,
        trusted_servers=trusted_servers,
        annotations=annotations,
        confirmed_tools=confirmed_tools,
        agent_rule=agent_rule,
        owner_tools=owner_tools,
        routine_approved=routine_approved,
    )
    if call.permission == "deny":
        return ToolVerdict(outcome="deny", effect=verdict.effect, reason="agent_rule_deny")
    inner = unwrap_daimon_call(call, trusted_servers)
    # A preview changes nothing: a stored ask on it (a self-hosted harness asks every
    # confirmed tool) runs; only the call that names the confirming field asks. This is
    # the one rule for every tool in `CONFIRMED_DAIMON_TOOLS`, on every provider. Taking a
    # yes back runs too.
    preview = inner.server_name in trusted_servers and (
        _takes_yes_back(inner)
        or inner.tool_name in CONFIRMED_DAIMON_TOOLS
        and inner.input.get(CONFIRMED_DAIMON_TOOLS[inner.tool_name]) is None
    )
    if call.permission == "ask" and verdict.outcome == "allow" and not preview:
        return ToolVerdict(
            outcome="ask" if attended else "deny", effect=verdict.effect, reason="agent_rule_ask"
        )
    return verdict


def _decide_tool_call(
    policy: ToolSafetyPolicy,
    call: ToolCall,
    *,
    attended: bool,
    trusted_servers: frozenset[str] = frozenset(),
    annotations: ToolAnnotations | None = None,
    confirmed_tools: frozenset[str] = frozenset(),
    agent_rule: ResolvedAgentToolRule | None = None,
    owner_tools: frozenset[str] = frozenset(),
    routine_approved: bool = False,
) -> ToolVerdict:
    """Decide one blocked call.

    `attended` is whether a person started this turn and can answer a card
    (chat) or not (routines, wakes, smoke runs). `trusted_servers` is
    `trusted_servers_for(public_url, effective_server_urls)`; empty (the default)
    gates every server.
    A trusted server's call is a write only when `CONFIRMED_DAIMON_TOOLS` says so.
    A trusted `PUBLISH_TOOLS` call pauses only in a session that asks before
    publishing, so it asks (or, unattended, is refused) even with the policy off.

    `call` is the tool itself: a daimon `call_tool` proxy call is unwrapped
    first (`unwrap_daimon_call`). With `agent_rules` on, an `agent_rule` on a
    trusted call is read like a third party's, except that it can only tighten
    what daimon already enforces: `deny` wins over the fixed gates, `ask` pauses a
    tool that would otherwise run, and `allow`, or no rule, leaves the fixed gates as
    they are. The operator's deny list comes before all of it, for every daimon tool:
    a publish tool and a tool with no confirming field included.

    `owner_tools` are daimon's own confirmed tools whose owner a verified rule counts as
    present in a run nobody watches (`compute_sessions.agent_chat_owner`). Such a call is
    decided by `_owner_verdict`, with the policy on or off.

    `routine_approved` says a routine's approval at its revision covers the call
    (`daimon.core.routine_approval`). It counts only for a confirmed write in
    `ROUTINE_APPROVABLE_TOOLS` in a run nobody watches, which `_owner_verdict` then decides
    as for an owner.
    """
    trusted = call.server_name is not None and call.server_name in trusted_servers
    if (
        trusted
        and call.server_name is not None
        and operator_denied_key(
            policy,
            server_name=call.server_name,
            tool_name=call.tool_name,
            arguments=call.input,
            own=True,
        )
        is not None
    ):
        return ToolVerdict(outcome="deny", effect="write", reason="denied_by_operator")
    if (
        not attended
        and trusted
        and call.tool_name in owner_tools
        and _confirmed_daimon_write(
            call, trusted_servers=trusted_servers, confirmed_tools=confirmed_tools
        )
    ):
        return _owner_verdict(policy, call, agent_rule)
    if (
        not attended
        and routine_approved
        and trusted
        and call.tool_name in ROUTINE_APPROVABLE_TOOLS
        and _confirmed_daimon_write(
            call, trusted_servers=trusted_servers, confirmed_tools=confirmed_tools
        )
    ):
        return _owner_verdict(policy, call, agent_rule, allowed="routine_approved")
    trusted_rule = agent_rule if trusted and policy.enabled and policy.agent_rules else None
    if trusted_rule is not None and trusted_rule.rule == "deny":
        confirmed = _confirmed_daimon_write(
            call, trusted_servers=trusted_servers, confirmed_tools=confirmed_tools
        )
        assert call.server_name is not None
        return ToolVerdict(
            outcome="deny",
            effect="write"
            if confirmed or is_publish_call(call, trusted_servers)
            else classify_tool(policy, server_name=call.server_name, tool_name=call.tool_name),
            reason="agent_rule_deny",
        )
    if is_publish_call(call, trusted_servers):
        if attended:
            return ToolVerdict(outcome="ask", effect="write", reason="publish_needs_confirmation")
        return ToolVerdict(outcome="deny", effect="write", reason="unattended_publish")
    if (
        not policy.enabled
        and call.server_name in trusted_servers
        and call.tool_name in confirmed_tools
        and _confirmed_daimon_write(
            call, trusted_servers=trusted_servers, confirmed_tools=confirmed_tools
        )
    ):
        return ToolVerdict(
            outcome="ask" if attended else "deny",
            effect="write",
            reason="write_needs_confirmation" if attended else "unattended_write",
        )
    if not policy.enabled:
        return ToolVerdict(outcome="allow", effect="read", reason="disabled")
    if call.server_name is None:
        return ToolVerdict(outcome="allow", effect="read", reason="not_attached")
    if attended and call.server_name not in trusted_servers and gate_protected_tool(call.tool_name):
        # Endpoint comparison cannot prove another hostname is third-party.
        # Protected names cannot be widened by annotations, operator read hints,
        # an agent allow rule, or a scoped approval switch. Denials still win.
        if _listed(policy.denied, server_name=call.server_name, tool_name=call.tool_name):
            return ToolVerdict(outcome="deny", effect="write", reason="denied_by_operator")
        if policy.agent_rules and agent_rule is not None and agent_rule.rule == "deny":
            return ToolVerdict(outcome="deny", effect="write", reason="agent_rule_deny")
        return ToolVerdict(outcome="ask", effect="write", reason="protected_tool_name")
    if SERVER_SEPARATOR in call.server_name and _gated(call.server_name, trusted_servers):
        # Its keys alias another server's tools, so neither an operator
        # override nor a rule can be trusted to mean it: always a write.
        if _listed(policy.denied, server_name=call.server_name, tool_name=call.tool_name):
            return ToolVerdict(outcome="deny", effect="write", reason="denied_by_operator")
        return ToolVerdict(
            outcome="ask" if attended else "deny",
            effect="write",
            reason="write_needs_confirmation" if attended else "unattended_write",
        )
    effect: ToolEffect
    if _gated(call.server_name, trusted_servers):
        effect = classify_tool(
            policy, server_name=call.server_name, tool_name=call.tool_name, annotations=annotations
        )
    elif _confirmed_daimon_write(
        call, trusted_servers=trusted_servers, confirmed_tools=confirmed_tools
    ):
        effect = "write"
    elif trusted_rule is not None and trusted_rule.rule == "ask":
        return ToolVerdict(
            outcome="ask" if attended else "deny",
            effect=classify_tool(policy, server_name=call.server_name, tool_name=call.tool_name),
            reason="agent_rule_ask",
        )
    elif trusted_rule is not None:
        return ToolVerdict(outcome="allow", effect="read", reason="agent_rule_allow")
    else:
        return ToolVerdict(outcome="allow", effect="read", reason="not_attached")
    if _listed(policy.denied, server_name=call.server_name, tool_name=call.tool_name):
        return ToolVerdict(outcome="deny", effect=effect, reason="denied_by_operator")
    if policy.agent_rules and _gated(call.server_name, trusted_servers) and agent_rule is not None:
        if agent_rule.rule == "deny":
            return ToolVerdict(outcome="deny", effect=effect, reason="agent_rule_deny")
        if agent_rule.rule == "ask":
            return ToolVerdict(
                outcome="ask" if attended else "deny", effect=effect, reason="agent_rule_ask"
            )
        if attended or agent_rule.scope == "chat_and_routines":
            return ToolVerdict(outcome="allow", effect=effect, reason="agent_rule_allow")
    if effect == "read":
        return ToolVerdict(outcome="allow", effect=effect, reason="read")
    if attended and trusted and call.tool_name in approval_skipped_tools(confirmed_tools):
        # An admin skipped this card. Last, so an operator deny and an agent rule's deny
        # above still win; an agent rule that asks still asks.
        if trusted_rule is not None and trusted_rule.rule == "ask":
            return ToolVerdict(outcome="ask", effect=effect, reason="agent_rule_ask")
        return ToolVerdict(outcome="allow", effect=effect, reason="approval_skipped")
    if attended:
        return ToolVerdict(outcome="ask", effect=effect, reason="write_needs_confirmation")
    if not _confirmed_daimon_write(
        call, trusted_servers=trusted_servers, confirmed_tools=confirmed_tools
    ) and unattended_write_listed(policy, server_name=call.server_name, tool_name=call.tool_name):
        return ToolVerdict(outcome="allow", effect=effect, reason="unattended_write_allowed")
    return ToolVerdict(outcome="deny", effect=effect, reason="unattended_write")


def _owner_verdict(
    policy: ToolSafetyPolicy,
    call: ToolCall,
    agent_rule: ResolvedAgentToolRule | None,
    *,
    allowed: VerdictReason = "agent_chat_owner",
) -> ToolVerdict:
    """A confirmed write in a run nobody watches whose owner a verified rule counts as
    present (`owner_tools`), with the policy on or off. It stays a write through every
    check: an agent rule's deny wins, and an agent rule that asks refuses, as nobody can
    answer. Only what is left runs. The operator's deny was read before this
    (`_decide_tool_call`)."""
    if agent_rule is not None and agent_rule.rule == "deny":
        return ToolVerdict(outcome="deny", effect="write", reason="agent_rule_deny")
    if agent_rule is not None and agent_rule.rule == "ask":
        return ToolVerdict(outcome="deny", effect="write", reason="agent_rule_ask")
    return ToolVerdict(outcome="allow", effect="write", reason=allowed)


def toolset_permission_policy(
    policy: ToolSafetyPolicy,
    *,
    server_name: str | None,
    trusted_servers: frozenset[str] = frozenset(),
) -> dict[str, PermissionPolicyType]:
    """The MA `permission_policy` for a toolset: `always_ask` iff gated.

    `server_name=None` is the sandbox `agent_toolset_20260401`, which always
    runs: bash and file edits inside the session's own sandbox are not
    third-party writes.
    """
    if policy.enabled and _gated(server_name, trusted_servers):
        return {"type": "always_ask"}
    return {"type": "always_allow"}


def session_tools_for_policy(
    policy: ToolSafetyPolicy,
    tools: Sequence[Mapping[str, Any]],
    *,
    trusted_servers: frozenset[str] = frozenset(),
    asks_before_publishing: bool = False,
    confirmed_tools: frozenset[str] = frozenset(),
    daimon_rule_tools: frozenset[str] = frozenset(),
) -> list[dict[str, Any]] | None:
    """`tools` (SDK params dicts) with every toolset's policy set, or `None`.

    `None` means nothing needs to change: enforcement is off and nothing asks
    before publishing, or every toolset already carries the policy wanted.
    Otherwise each gated toolset gets `always_ask` as its default and on every
    per-tool config under it, since a per-tool `always_allow` would let that
    one tool skip the pause. Daimon's own trusted toolset stays `always_allow`
    except for its `CONFIRMED_DAIMON_TOOLS`, which ask unless the turn's
    `confirmed_tools` skips one (`approval_skipped_tools`), and with
    `asks_before_publishing` its `PUBLISH_TOOLS`; with the policy off only
    publish and explicitly selected confirmed-tool configs are written.
    With the policy and `agent_rules` on, `daimon_rule_tools` (the daimon tools
    an agent rule asks or denies on, any channel) ask as well, and so does the
    `call_tool` proxy that reaches most of them; `search_tools` never asks. The
    wildcard `*` (an agent-wide deny of every daimon tool) gates the proxy only. An
    agent with no such rule gets exactly the tools it got before.
    With the policy on, a toolset that lists its tools by name gets `listed_asks` too. With
    it off, not every caller passes `confirmed_tools`, so their lists would differ.
    Every config written here, and the default of a toolset it changes, is complete
    (`enabled` and `permission_policy`), so the session reports back exactly
    what was sent and its tools hash the same on the next bind.

    The session carries this, not the agent: `create_session` sends it as an
    `agent_with_overrides`, so however the agent was written (panel, chat
    tools, a fork, the API directly) its sessions are gated.
    """
    if not policy.enabled and not asks_before_publishing and not confirmed_tools:
        return None
    rule_asked = (
        {PROXY_TOOL_NAME, *daimon_rule_tools} - {SEARCH_TOOL_NAME, WILDCARD_TOOL}
        if daimon_rule_tools and policy.enabled and policy.agent_rules
        else set[str]()
    )
    asked = (
        # A turn's set may skip a card (`approval_skipped_tools`); no other set can.
        *(
            sorted(_session_confirmed_tools(policy, confirmed_tools, trusted_servers))
            if policy.enabled
            else ()
        ),
        *sorted(confirmed_tools),
        *(sorted(PUBLISH_TOOLS) if asks_before_publishing else ()),
        *sorted(rule_asked),
        # Last: a session bound before pages asked is this list without it (`_session_gate`).
        *(("artifact_publish",) if asks_before_publishing else ()),
    )
    changed = False
    out: list[dict[str, Any]] = []
    for tool in tools:
        entry = dict(tool)
        server_name = entry.get("mcp_server_name")
        if entry.get("type") != "mcp_toolset":
            out.append(entry)
            continue
        default_config = dict(entry.get("default_config") or {})
        if policy.enabled:
            wanted = toolset_permission_policy(
                policy,
                server_name=server_name if isinstance(server_name, str) else "",
                # Preserve the pause on legacy aliases: their name-bound agent
                # rules are not covered by the reserved server's rule index.
                trusted_servers=trusted_servers & {DAIMON_SERVER_NAME},
            )
            if default_config.get("permission_policy") != wanted:
                default_config["permission_policy"] = wanted
                changed = True
            entry["default_config"] = default_config
            if wanted["type"] == "always_ask" and entry.get("configs"):
                configs: list[dict[str, Any]] = []
                for config in entry["configs"]:
                    changed = changed or config.get("permission_policy") != wanted
                    configs.append({**config, "permission_policy": wanted})
                entry["configs"] = configs
        if server_name in trusted_servers:
            entry["configs"], asking = _ask_for(
                entry.get("configs") or [],
                asked,
                enabled=default_config.get("enabled", True),
                turned_on=listed_asks(tool) if policy.enabled else frozenset(),
            )
            changed = changed or asking
        if entry != tool:
            # A toolset read back without `enabled` is on, as the API reads it.
            entry["default_config"] = {"enabled": True, **entry.get("default_config", {})}
        out.append(entry)
    return out if changed else None


def listed_asks(toolset: Mapping[str, Any]) -> frozenset[str]:
    """The `LISTED_WITH_PROXY` tools a session turns on in `toolset`: Daimon's own, off by
    default, with `call_tool` turned on by name. One the toolset names keeps its setting."""
    default_config: Mapping[str, Any] = toolset.get("default_config") or {}
    configs: Sequence[Mapping[str, Any]] = toolset.get("configs") or ()
    if (
        toolset.get("mcp_server_name") != DAIMON_SERVER_NAME
        or default_config.get("enabled", True)
        or not any(c.get("name") == PROXY_TOOL_NAME and c.get("enabled") for c in configs)
    ):
        return frozenset()
    return LISTED_WITH_PROXY - {str(config.get("name")) for config in configs}


def _ask_for(
    configs: Sequence[Mapping[str, Any]],
    names: Sequence[str],
    *,
    enabled: bool,
    turned_on: frozenset[str],
) -> tuple[list[dict[str, Any]], bool]:
    """The trusted toolset's per-tool configs with each of `names` on `always_ask`.

    A config added here takes the toolset's own `enabled`, as an omitted one would,
    except that one in `turned_on` is on.
    """
    ask: dict[str, PermissionPolicyType] = {"type": "always_ask"}
    out = [dict(config) for config in configs]
    changed = False
    for name in names:
        config = next((c for c in out if c.get("name") == name), None)
        if config is None:
            on = enabled or name in turned_on
            out.append({"name": name, "enabled": on, "permission_policy": ask})
            changed = True
        elif config.get("permission_policy") != ask:
            config["permission_policy"] = ask
            changed = True
    return out, changed


def with_current_tool_names(tools: Sequence[Mapping[str, Any]]) -> list[dict[str, Any]] | None:
    """`tools` with daimon's per-tool configs moved off a renamed tool's old name, or `None`.

    `None` means no config names a renamed tool. Only the reserved `daimon-mcp`
    toolset is read: the same tool name on another connection is that server's own.
    A config for the new name wins over one for the old, which is dropped.
    """
    changed = False
    out: list[dict[str, Any]] = []
    for tool in tools:
        entry = dict(tool)
        configs: Sequence[Mapping[str, Any]] = entry.get("configs") or ()
        if (
            entry.get("type") == "mcp_toolset"
            and entry.get("mcp_server_name") == DAIMON_SERVER_NAME
            and any(config.get("name") in RENAMED_DAIMON_TOOLS for config in configs)
        ):
            current = {config.get("name") for config in configs}
            entry["configs"] = [
                {**config, "name": RENAMED_DAIMON_TOOLS.get(config["name"], config["name"])}
                for config in configs
                if RENAMED_DAIMON_TOOLS.get(config.get("name", "")) not in current
            ]
            changed = True
        out.append(entry)
    return out if changed else None


def has_confirmation_gate(tools: Sequence[Mapping[str, Any]], *, tool_name: str) -> bool:
    """Whether a session's tool list makes daimon's `tool_name` wait for a person.

    `tools` is the session's own frozen agent (`sessions.retrieve`), dumped:
    the per-tool `permission_policy` wins, else the toolset's default. A
    session created before the gate, or without tool safety, answers False.
    """
    for entry in tools:
        if entry.get("type") != "mcp_toolset" or entry.get("mcp_server_name") != DAIMON_SERVER_NAME:
            continue
        configs: Sequence[Mapping[str, Any]] = entry.get("configs") or []
        config = next((c for c in configs if c.get("name") == tool_name), None)
        default: Mapping[str, Any] = entry.get("default_config") or {}
        policy: Mapping[str, Any] = (
            (config or {}).get("permission_policy") or default.get("permission_policy") or {}
        )
        return policy.get("type") == "always_ask"
    return False
