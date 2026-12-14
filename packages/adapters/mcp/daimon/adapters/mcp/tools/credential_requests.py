"""Post requester-only private forms for agent keys, MCP tokens and GitHub access.

These tools create single-use, expiring request rows and post a target-naming
card through the caller's platform. Secret values never enter tool arguments.
Submission checks requester identity. Adding a new key is a contribution;
MCP connections and skill imports also mutate the shared agent spec, so they
require server-admin rights. Replacing an existing key also requires admin rights.
`daimon.core.operation_policy` decides these here, *before* the mint. A refusal
posts no card at all —
nobody is asked for a secret they were never going to be allowed to save. A
skill-repo request naming a defaults-managed agent is refused for everyone,
since its skills could never be attached.
"""

from __future__ import annotations

import re
import uuid
from datetime import UTC, datetime
from typing import Annotated, Final
from urllib.parse import urlparse, urlsplit

from anthropic.types.beta import BetaManagedAgentsAgent
from daimon.adapters.mcp.auth.resolver import AuthIdentity
from daimon.adapters.mcp.runtime import McpRuntime
from daimon.adapters.mcp.tools._call_place import place_for, switch_for
from daimon.adapters.mcp.tools._channel_policy import turn_origin_place
from daimon.adapters.mcp.tools._ctx import _auth  # pyright: ignore[reportPrivateUsage]
from daimon.adapters.mcp.tools._owner import caller_owns_agent
from daimon.adapters.mcp.tools._pin_guard import require_pin_write_access
from daimon.adapters.mcp.tools.discord import (
    _post_credential_button_impl,  # pyright: ignore[reportPrivateUsage]
)
from daimon.adapters.mcp.tools.discord._credential_button import (
    edit_card_replaced as edit_discord_card_replaced,
)
from daimon.adapters.mcp.tools.reachability import (
    admin_caller,
    target_facts,
)
from daimon.adapters.mcp.tools.setup_target import (
    get_web_turn_origin,
    origin_channel_id,
    refuse_helper,
    require_turn_origin,
    resolve_setup_agent,
)
from daimon.adapters.mcp.tools.slack._credential_button import (
    _post_slack_credential_button_impl,  # pyright: ignore[reportPrivateUsage]
)
from daimon.adapters.mcp.tools.slack._credential_button import (
    edit_card_replaced as edit_slack_card_replaced,
)
from daimon.adapters.mcp.tools.teams._send import (
    _post_teams_credential_card_impl,  # pyright: ignore[reportPrivateUsage]
    edit_teams_card_state,
)
from daimon.core import key_saves, space_reads
from daimon.core.access_policy import DM_SCOPE_PREFIX
from daimon.core.agent_pins import agent_pin_names
from daimon.core.config import PollableTool, load_watches_settings
from daimon.core.continuity.continuation import MAX_REQUESTED_WORK, sanitize_requested_work
from daimon.core.continuity.messages import YOU_CHOOSE
from daimon.core.credential_requests import (
    DEFAULT_TTL,
    ENV_FILE_TARGET,
    CredentialRequestKind,
    mcp_permission_message,
    mint_request_token,
)
from daimon.core.defaults.mcp_merge import (
    get_reserved_mcp_rejection,
)
from daimon.core.defaults.metadata import MA_METADATA_KEY_MANAGED
from daimon.core.env_file import (
    MEMBER_SECRET_SUFFIX_HINT,
    env_alias_shadowed,
    env_name_problem,
    env_shadow_phrase,
)
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.mcp_attach import decide_mcp_connect
from daimon.core.mcp_oauth.urls import McpUrlError, assert_public_host
from daimon.core.mcp_server_url import ascii_mcp_url, same_ascii_mcp_url
from daimon.core.mux_backend import resource_scope
from daimon.core.mux_compat import retrieve_agent
from daimon.core.operation_policy import (
    OperationKind,
    PolicyOutcome,
    TargetFacts,
    decide_operation,
)
from daimon.core.stores.agent_files import agent_env_writes_allowed, get_agent_file
from daimon.core.stores.credential_requests import (
    create_credential_request,
    list_live_credential_requests,
    supersede_credential_request,
    update_credential_request_message,
)
from daimon.core.stores.domain import CredentialRequestRow, TurnOriginRow
from daimon.core.stores.turn_origins import get_active_origin
from daimon.core.stores.watch_credentials import forget_watch_credential
from daimon.core.stores.web_notices import WebCredentialNotice, send_web_notice
from daimon.core.tool_safety import DAIMON_SERVER_NAME, get_mcp_server_name_rejection
from daimon.core.turn_keys import list_turn_key_names
from fastmcp import Context, FastMCP
from fastmcp.exceptions import ToolError
from pydantic import BaseModel, ConfigDict, Field
from sqlalchemy.ext.asyncio import AsyncSession

# Mirrors packages/adapters/discord/daimon/adapters/discord/agent_setup/credentials.py's
# _POSIX_KEY_RE. Duplicated rather than imported: the Discord adapter and the
# MCP adapter cannot import each other (import-linter's independence
# contract), and this rule is small enough not to warrant a core lift.
_POSIX_KEY_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")


def _caller_is_admin(auth: AuthIdentity) -> bool:
    """Whether this caller may REQUEST a key outside the member allowlist.

    The live configuration verdict is the middleware’s gate; account roles
    never cache delegated authority. The verified platform principal is
    ADMIN, or the token is an internal CLI/scheduler/headless token carrying
    the admin claim. An agent-scoped key (`auth.agent_id` set) re-derives its
    role from the account that owns it, which may be an admin — so it is
    treated as a member here regardless, as `self_write_file` is.

    This only decides whether the card may be minted. The value is written
    when a person submits the form, and the Discord and Slack submit paths
    re-check that person's live platform admin status against the same name
    policy, so a mint by an admin-capable token never lets a member store an
    admin-only name.
    """
    return auth.admin_for() and auth.agent_id is None


_PENDING_TASK_DESCRIPTION = (
    "The work that should run once the value is saved, in the person's words "
    "— a script, a file, a question. Omit it when they only asked to save "
    "or replace the key; the request itself is never a task."
)

#: Words that mark work beyond the save itself. A `pending_task` that names the
#: key, server or repo but carries none of these is the request restated, not a
#: task waiting on it.
_WORK_WORDS: Final[tuple[str, ...]] = (
    "run",
    "finish",
    "append",
    "write",
    "fetch",
    "pull",
    "analy",
    "plot",
    "report",
    "build",
    "test",
    "deploy",
    "continue",
    "update",
    "generate",
    "compute",
    "query",
    "summar",
)

#: What the model should say once the card is up. The card already carries the
#: expiry as a live timestamp, the requester restriction and who can use the
#: value; a model paraphrasing any of those writes a sentence that stops being
#: true as it ages, and repeats what the reader can already see.
_REPLY_POINTS_AT_THE_FORM = (
    "Reply with at most one short sentence pointing to the form below, or "
    "nothing more if a form was all they asked for. Do not mention when it "
    "expires, who can open it, or who can use the key — the card says that."
)


class RequestCredentialResult(BaseModel):
    """Result of minting and posting a credential-request button."""

    model_config = ConfigDict(frozen=True)

    kind: CredentialRequestKind
    target: str
    message_id: str
    instruction: str
    """What to say about the posted card."""


def _named_single_key(text: str) -> str | None:
    """Return the one key name `text` spells out, or None when it names none.

    A file form is for several keys; a sentence carrying an UPPER_SNAKE word
    (`TOGGL_API_TOKEN`) names exactly one, and handing that person a whole
    `.env` upload is the mismatch this catches. A service name on its own
    ("the Higgsfield key") carries no underscore and names nothing here — the
    file form is still the right answer when the key argument is omitted.
    """
    for word in re.split(r"[^A-Za-z0-9_]+", text):
        if "_" in word and word.isupper() and _POSIX_KEY_RE.fullmatch(word):
            return word
    return None


def _require_requestable_platform(auth: AuthIdentity) -> str:
    """Refuse before the mint when the click could never be dispatched.

    The row is minted before the button is posted, so a caller whose platform
    context cannot carry a button (no bound identity, or a Slack caller with
    no workspace) must be refused here — after the mint the failure surfaces
    as "created but posting failed", leaving a dead row behind.
    """
    if auth.platform_user_id is None:
        raise ToolError("credential requests require a platform-bound identity")
    if auth.platform == "slack" and auth.external_id is None:
        raise ToolError("credential requests require a chat context")
    return auth.platform_user_id


async def _require_origin(
    runtime: McpRuntime, auth: AuthIdentity, origin_context_id: str | None
) -> TurnOriginRow:
    """The turn's origin: a web chat's when the id names one, else the chat platform's."""
    web = await get_web_turn_origin(runtime, auth, origin_context_id)
    return refuse_helper(
        web if web is not None else await require_turn_origin(runtime, auth, origin_context_id)
    )


def _bounded_pending_task(pending_task: str | None, *, echoes: tuple[str, ...]) -> str | None:
    """Return the waiting task to persist, or None when it says nothing.

    `sanitize_requested_work` nulls out an empty, too-short, or name-echoing
    string; the slice is the caller's half of that contract (the sanitizer
    deliberately does not truncate). The echoes are the agent name and the
    target, the two strings a model restates instead of describing work.

    On top of that sits a heuristic backstop for a save-only request: text that
    names one of those and carries no word signalling work beyond the save
    ("give daimon a HIGGSFIELD_API_KEY so people can try it here") is the ask
    itself, and persisting it would buy a billed continuation for a request
    that ended at the card. The guidance in `defaults/` is the rule; this only
    catches the case where the model passed the ask back anyway. Text that does
    name work is kept even when it repeats the key name ("once
    TOGGL_API_TOKEN is saved, run /root/work/toggl_report.py").
    """
    work = sanitize_requested_work(pending_task, echoes=echoes)
    if work is None:
        return None
    normalized = work.lower()
    names_a_target = any(echo.strip().lower() in normalized for echo in echoes if echo.strip())
    describes_work = any(word in normalized for word in _WORK_WORDS)
    if names_a_target and not describes_work:
        return None
    return work[:MAX_REQUESTED_WORK]


async def _resolve_agent_uuid(
    runtime: McpRuntime,
    auth: AuthIdentity,
    agent_name: str,
    expected_ma_agent_id: str | None,
    origin: TurnOriginRow,
) -> tuple[uuid.UUID, BetaManagedAgentsAgent]:
    """Return the derived agent UUID and the MA agent it was derived from.

    The MA agent is threaded back out rather than discarded because the minted
    row now records which agent the control targets (`target_ma_agent_id` /
    `target_name`), and re-resolving it at the mint site would be a second
    round trip that could disagree with this one.
    """
    if expected_ma_agent_id is None:
        if agent_name == origin.configuration_target_name:
            expected_ma_agent_id = origin.configuration_target_ma_agent_id
        elif agent_name == origin.responder_name:
            expected_ma_agent_id = origin.responder_ma_agent_id
    ma_agent = await resolve_setup_agent(
        runtime,
        auth,
        name=agent_name,
        expected_ma_agent_id=expected_ma_agent_id,
        location_channel_id=origin_channel_id(origin),
    )
    agent_uuid = derive_agent_uuid(tenant_id=auth.tenant_id, ma_agent_id=str(ma_agent.id))
    return agent_uuid, ma_agent


async def _decide_attachment_write(
    runtime: McpRuntime,
    auth: AuthIdentity,
    operation: OperationKind,
    *,
    ma_agent: BetaManagedAgentsAgent,
) -> tuple[PolicyOutcome, TargetFacts]:
    """Decide an attachment-family `operation` by this caller against `ma_agent`.

    An admin is allowed on any target (that is the first-run onboarding step),
    a non-admin is refused on a defaults-managed agent and on one that
    currently answers somewhere in the tenant outside the channels they
    administer. The reachability read is paid for only when the policy says
    the answer actually depends on it.
    """
    facts = await target_facts(
        runtime,
        auth,
        operation,
        agent_names=agent_pin_names(ma_agent.name, ma_agent.metadata),
        ma_agent_id=str(ma_agent.id),
        is_daimon_managed=ma_agent.metadata.get(MA_METADATA_KEY_MANAGED) == "true",
    )
    return decide_operation(
        operation,
        is_admin=auth.admin_for(),
        target=facts,
    ), facts


async def _require_key_replacement_allowed(
    runtime: McpRuntime,
    auth: AuthIdentity,
    *,
    ma_agent: BetaManagedAgentsAgent,
    key: str,
    adding: str | None = None,
) -> None:
    """Raise before the mint when this caller may not replace an existing key.

    `adding` is set when `key` is not being overwritten but shadowed: a
    different name (`adding`) the same tool reads as `key`.
    """
    outcome, _facts = await _decide_attachment_write(
        runtime, auth, "key_replace", ma_agent=ma_agent
    )
    shared = "is shared with everyone here"
    if outcome in ("managed_agent", "needs_admin") and adding is not None:
        raise ToolError(
            f"'{ma_agent.name}' {shared}, and adding '{adding}' "
            f"{env_shadow_phrase(adding, key)}. That needs an "
            "admin, and the caller is not "
            f"one. Nothing changed: the existing '{key}' is still in use and no card "
            f"was posted. Tell them an admin can ask Daimon to replace '{key}' on "
            f"'{ma_agent.name}'. Do not ask anyone for the value here and do not retry."
        )
    if outcome in ("managed_agent", "needs_admin"):
        raise ToolError(
            f"'{ma_agent.name}' {shared}, so replacing the key "
            f"'{key}' it already has needs an admin, and the caller "
            f"is not one. Nothing changed: the existing '{key}' is still in use and no "
            "card was posted. Tell them an admin can ask Daimon to replace the "
            f"'{key}' key on '{ma_agent.name}'. Do not ask anyone for the value here "
            "and do not retry."
        )


async def _require_mcp_replacement_allowed(
    runtime: McpRuntime,
    auth: AuthIdentity,
    *,
    ma_agent: BetaManagedAgentsAgent,
    agent_id: uuid.UUID,
    server_name: str,
    url: str,
    shares_token: bool,
) -> None:
    """Raise before the mint when this connection would replace what a non-admin may not.

    `mcp_replace` is an attachment operation: repointing an existing server
    name, or overwriting the agent's shared token for a URL, on an agent that
    answers somewhere in the tenant (or a defaults-managed one) needs an admin.
    The submit path decides it again against the person who submits.
    """
    decision = await decide_mcp_connect(
        runtime.session_factory,
        tenant_id=auth.tenant_id,
        agent=ma_agent,
        agent_id=agent_id,
        server_name=server_name,
        url=url,
        platform=auth.platform or "",
        caller=admin_caller(auth),
        default=runtime.deployment_default,
        shares_token=shares_token,
        owned=await caller_owns_agent(runtime, auth, str(ma_agent.id)),
    )
    if decision.refused:
        raise ToolError(
            f"{mcp_permission_message(ma_agent.name)} Nothing changed and no card was posted. "
            f"Tell the person in one line that an admin can say: connect {server_name} "
            f"to {ma_agent.name}. Do not retry under another name."
        )


async def _supersede_live_siblings(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    agent_id: uuid.UUID,
    requester_platform_user_id: str,
    origin_thread_id: str,
    now: datetime,
    kind: CredentialRequestKind,
) -> list[CredentialRequestRow]:
    """Retire every form this person already has open here, and return them.

    A corrected request used to leave its predecessor live, so one thread held
    two buttons for one intent and the stale one asked for the wrong thing.
    Scope is deliberately narrow — same requester, same thread, same agent —
    so a second person's form and another agent's form are untouched.

    Runs in the mint's own transaction, so the retirement and the new row
    commit together: there is never a moment with no live form at all. A row
    someone is submitting right this second wins its own UPDATE and is left
    out of the returned list, so no card is edited out from under them.
    """
    live = await list_live_credential_requests(
        session,
        tenant_id=tenant_id,
        agent_id=agent_id,
        requester_platform_user_id=requester_platform_user_id,
        origin_thread_id=origin_thread_id,
        now=now,
    )
    retired: list[CredentialRequestRow] = []
    for row in live:
        # A watch key is the person's own, not the agent's: neither kind retires the other.
        if (row.kind == "watch_credential") != (kind == "watch_credential"):
            continue
        if await supersede_credential_request(session, token=row.token, now=now) is not None:
            retired.append(row)
    return retired


async def _mint_and_post(
    runtime: McpRuntime,
    auth: AuthIdentity,
    *,
    kind: CredentialRequestKind,
    target: str,
    mcp_server_url: str | None,
    agent_id: uuid.UUID,
    ma_agent: BetaManagedAgentsAgent,
    requester_platform_user_id: str,
    agent_name: str,
    purpose: str,
    channel_id: str,
    origin: TurnOriginRow,
    requested_work: str | None,
    replaces_updated_at: datetime | None = None,
    branch: str | None = None,
    changes_agent: bool = True,
    audience: str | None = None,
) -> RequestCredentialResult:
    on_web = origin.platform == "web"
    if on_web and kind != "env":
        # The web chat's card holds one named key; files and connections need a chat app.
        raise ToolError(
            "This can't be set up from the web app. Ask for one named key, "
            "or set this up from a chat app."
        )
    # A watch key is the requester's own and changes nothing on the agent.
    if changes_agent:
        await require_pin_write_access(
            runtime,
            auth,
            ma_agent=ma_agent,
            origin=origin,
            action=None,
        )
    # A tool-supplied channel cannot redirect a private-input request.
    channel_id = (
        origin.parent_channel_id if auth.platform == "slack" and not on_web else origin.thread_id
    )
    if auth.platform == "teams" and runtime.teams_client is None:
        raise ToolError("Teams tools are not configured on this server")
    token = mint_request_token()
    now = datetime.now(UTC)
    expires_at = now + DEFAULT_TTL
    # The card says who will pick the work back up; an origin with no
    # responder name is the headless case, where the built-in agent's name is
    # the only honest thing to print.
    responder_name = origin.responder_name or "Daimon"
    # The card lands in the origin's own conversation, so it is posted from there.
    origin_place = turn_origin_place(origin)
    async with runtime.session_factory.begin() as session:
        active_origin = await get_active_origin(
            session,
            origin_id=origin.id,
            tenant_id=auth.tenant_id,
            account_id=auth.account_id,
            platform=origin.platform,
            now=now,
            for_update=True,
        )
        if active_origin is None:
            raise ToolError("That conversation timed out before the request. Ask again there.")
        retired = await _supersede_live_siblings(
            session,
            tenant_id=auth.tenant_id,
            agent_id=agent_id,
            requester_platform_user_id=requester_platform_user_id,
            origin_thread_id=origin.thread_id,
            now=now,
            kind=kind,
        )
        row = await create_credential_request(
            session,
            token=token,
            kind=kind,
            tenant_id=auth.tenant_id,
            agent_id=agent_id,
            account_id=auth.account_id,
            target=target,
            mcp_server_url=mcp_server_url,
            requester_platform_user_id=requester_platform_user_id,
            channel_id=channel_id,
            expires_at=expires_at,
            idempotency_key=uuid.uuid4(),
            target_ma_agent_id=str(ma_agent.id),
            target_name=ma_agent.name,
            requested_work=requested_work,
            responder_name=responder_name,
            replaces_updated_at=replaces_updated_at,
            platform=origin.platform,
            parent_channel_id=origin.parent_channel_id,
            origin_thread_id=origin.thread_id,
        )
    try:
        if on_web:
            # The web process raises the card when the notice below arrives.
            message_id = str(row.idempotency_key)
        elif auth.platform == "slack":
            message_id = await _post_slack_credential_button_impl(
                runtime,
                auth,
                channel_id=channel_id,
                # A /dm-me conversation's thread is its private scope ("dm:<uuid>"),
                # not a Slack ts: the card goes to the top of the DM.
                thread_ts=None
                if origin.thread_id.startswith(DM_SCOPE_PREFIX)
                else origin.thread_id,
                kind=kind,
                target=target,
                token=token,
                agent_name=agent_name,
                purpose=purpose,
                expires_at=expires_at,
                responder_name=responder_name,
                mcp_server_url=mcp_server_url,
                branch=branch,
                origin=origin_place,
                audience=audience,
            )
        elif auth.platform == "teams":
            message_id = await _post_teams_credential_card_impl(
                runtime, auth, row=row, origin=origin_place, audience=audience
            )
        else:
            message_id = await _post_credential_button_impl(
                runtime,
                auth,
                channel_id=channel_id,
                kind=kind,
                target=target,
                token=token,
                agent_name=agent_name,
                purpose=purpose,
                expires_at=expires_at,
                responder_name=responder_name,
                mcp_server_url=mcp_server_url,
                branch=branch,
                origin=origin_place,
                audience=audience,
            )
    except ToolError as exc:
        # The row already exists (single-use + TTL bound it regardless), but
        # with no live button it is silently unusable — say so rather than
        # letting the caller believe the request succeeded.
        raise ToolError(
            f"credential request was created but posting the button failed: {exc}"
        ) from exc
    async with runtime.session_factory.begin() as session:
        await update_credential_request_message(session, token=token, posted_message_id=message_id)
        if on_web:
            await send_web_notice(
                session,
                WebCredentialNotice(thread_id=origin.thread_id, request_id=row.idempotency_key),
            )
    # Only now that the replacement is visible: an edit that lands first would
    # point the reader at a "newer form below" that does not exist yet.
    for old in retired:
        if on_web:
            # A superseded web card fails on save; the web app shows the newer one.
            continue
        if auth.platform == "slack":
            await edit_slack_card_replaced(runtime, auth, row=old)
        elif auth.platform == "teams":
            await edit_teams_card_state(runtime, row=old, state="replaced")
        else:
            await edit_discord_card_replaced(runtime, row=old)
    return RequestCredentialResult(
        kind=kind,
        target=target,
        message_id=message_id,
        instruction=_REPLY_POINTS_AT_THE_FORM,
    )


async def _request_agent_key_impl(
    runtime: McpRuntime,
    auth: AuthIdentity,
    *,
    agent_name: str,
    key: str | None,
    purpose: str,
    channel_id: str,
    pending_task: str | None = None,
    origin_context_id: str | None = None,
    expected_ma_agent_id: str | None = None,
) -> RequestCredentialResult:
    requester = _require_requestable_platform(auth)
    if key is not None:
        problem = env_name_problem(key, is_admin=_caller_is_admin(auth))
        if problem == "bad_name":
            raise ToolError(
                "key must match [A-Za-z_][A-Za-z0-9_]* "
                "(letters, digits, underscores; must not start with a digit)"
            )
        if problem == "reserved_name":
            raise ToolError(
                f"{key} is a reserved name: it changes how the agent's shell, git, "
                "interpreters or HTTP clients run, so it cannot be stored as a key."
            )
        if problem == "not_credential_name":
            raise ToolError(
                f"{key} is not a secret name a member can add. Use a name ending in "
                f"{MEMBER_SECRET_SUFFIX_HINT}. An admin can add identity, account, "
                "region and URL names."
            )
    if key is None:
        named = _named_single_key(purpose)
        if named is not None:
            raise ToolError(
                f"You named one key ({named}); pass it as `key` instead of requesting a file."
            )
    async with runtime.session_factory() as session:
        writable = agent_env_writes_allowed(session)
    if not writable:
        # Fail closed before anyone is asked for a value that could not be stored
        # encrypted. Tell the model plainly so it relays the operator step.
        raise ToolError(
            "This Daimon install has no encryption key yet, so agent keys can't be "
            "saved and no card was posted. Tell them in plain words: nothing was "
            "saved, and whoever runs this Daimon install must add an encryption key "
            "first. Do not name settings or environment variables, and do not ask for "
            "the value in chat."
        )
    origin = await _require_origin(runtime, auth, origin_context_id)
    agent_id, ma_agent = await _resolve_agent_uuid(
        runtime, auth, agent_name, expected_ma_agent_id, origin
    )
    # No key name means a whole-file import, which names no single key and
    # replaces nothing by compare-and-set: the file form merges.
    kind: CredentialRequestKind = "env_file" if key is None else "env"
    target = ENV_FILE_TARGET if key is None else key
    replaces_updated_at: datetime | None = None
    found = await _form_space(runtime, auth)
    audience: str | None = None
    if found is not None:
        here, space = found
        audience = YOU_CHOOSE if space is None else here.label(space)
        if key is not None and space is not None:
            replaces_updated_at = await _space_replacement(
                runtime, auth, here=here, space=space, ma_agent=ma_agent, key=key
            )
        elif key is not None:
            # The person chooses the Space in the form: it replaces the one copy among their
            # Spaces as it stands now, and the submission decides who may replace it.
            try:
                replaces_updated_at = await key_saves.asked_version(
                    runtime.session_factory, here, key
                )
            except key_saves.KeySaveRefused as refused:
                raise ToolError(_NO_FORM + str(refused)) from None
    elif key is not None:
        async with runtime.session_factory() as session:
            existing = await get_agent_file(
                session, tenant_id=auth.tenant_id, agent_id=agent_id, key=key
            )
        if existing is not None:
            await _require_key_replacement_allowed(runtime, auth, ma_agent=ma_agent, key=key)
            # The card promises "the value as it stands right now"; the
            # submit path compares against this timestamp and refuses a
            # write that would clobber someone else's later change.
            replaces_updated_at = existing.updated_at
        else:
            # A different name the same tool reads as this credential (GH_TOKEN
            # beside GITHUB_TOKEN) retargets it as surely as an overwrite, so it
            # takes the same gate. The submit path re-decides it for the person
            # who actually submits.
            async with runtime.session_factory() as session:
                held = await list_turn_key_names(
                    session, tenant_id=auth.tenant_id, agent_id=agent_id
                )
            shadowed = env_alias_shadowed(key, held)
            if shadowed is not None:
                await _require_key_replacement_allowed(
                    runtime, auth, ma_agent=ma_agent, key=shadowed, adding=key
                )
    return await _mint_and_post(
        runtime,
        auth,
        kind=kind,
        target=target,
        mcp_server_url=None,
        agent_id=agent_id,
        ma_agent=ma_agent,
        requester_platform_user_id=requester,
        agent_name=agent_name,
        purpose=purpose,
        channel_id=channel_id,
        origin=origin,
        requested_work=_bounded_pending_task(pending_task, echoes=(agent_name, target)),
        replaces_updated_at=replaces_updated_at,
        audience=audience,
    )


_NO_FORM = "No form was posted. Tell the person in plain words: "


async def _form_space(
    runtime: McpRuntime, auth: AuthIdentity
) -> tuple[key_saves.Here, uuid.UUID | None] | None:
    """None Off and Report only: the key goes to the agent, as before. Spaces On, where the
    form's key will go: the place's Space, or None for a private form whose person is in
    two or more Spaces (the form asks "Who can use this key"). A key that would reach
    nobody, or that this person may not save here, posts no form."""
    mode = await space_reads.key_mode(switch_for(runtime, auth))
    if mode == "by agent":
        return None
    if mode == "none":
        raise ToolError(space_reads.unknown_key_text("the key form"))
    place = await place_for(runtime, auth)()
    here = await key_saves.form_here(runtime.session_factory, place, admin=auth.admin_for())
    if not here.in_room and len(here.choices) > 1:
        return here, None
    try:
        return here, here.target(None)
    except key_saves.KeySaveRefused as refused:
        raise ToolError(_NO_FORM + str(refused)) from None


async def _space_replacement(
    runtime: McpRuntime,
    auth: AuthIdentity,
    *,
    here: key_saves.Here,
    space: uuid.UUID,
    ma_agent: BetaManagedAgentsAgent,
    key: str,
) -> datetime | None:
    """Spaces On: the copy of `key` in `space` the form replaces (its change time), or None
    for a new name there, after the same replacement checks as by agent."""
    async with runtime.session_factory() as session:
        held = await key_saves.held_in(session, here, space)
    existing = held.get(key)
    try:
        key_saves.may_change(here, existing)
    except key_saves.KeySaveRefused as refused:
        raise ToolError(_NO_FORM + str(refused)) from None
    if existing is not None:
        await _require_key_replacement_allowed(runtime, auth, ma_agent=ma_agent, key=key)
        return existing.updated_at
    shadowed = env_alias_shadowed(key, held)
    if shadowed is not None:
        await _require_key_replacement_allowed(
            runtime, auth, ma_agent=ma_agent, key=shadowed, adding=key
        )
    return None


def _reject_reserved_server(runtime: McpRuntime, *, server_name: str, url: str) -> None:
    """The deployment's own daimon-mcp entry can never be the target of a credential.

    Same gate as `attach_mcp_server`: a grant or token stored at the public URL
    would take the slot the per-agent JWT needs, and the vault bootstrap
    would 409 on every session create with nothing to heal it.
    """
    public_url = runtime.settings.mcp.public_url
    rejection = get_mcp_server_name_rejection(server_name) or get_reserved_mcp_rejection(
        server_name=server_name,
        url=url,
        public_url=str(public_url) if public_url is not None else None,
    )
    if rejection is not None:
        raise ToolError(rejection)


async def _request_mcp_token_impl(
    runtime: McpRuntime,
    auth: AuthIdentity,
    *,
    agent_name: str,
    server_name: str,
    url: str,
    channel_id: str,
    pending_task: str | None = None,
    origin_context_id: str | None = None,
    expected_ma_agent_id: str | None = None,
) -> RequestCredentialResult:
    requester = _require_requestable_platform(auth)
    if urlparse(url).scheme not in ("http", "https"):
        raise ToolError("connection URL must be http or https")
    try:
        assert_public_host(url, what="connection URL")
    except McpUrlError as err:
        raise ToolError(str(err)) from err
    _reject_reserved_server(runtime, server_name=server_name, url=url)
    # Normalise the trailing slash once, here, before the URL is persisted.
    # The vault stores it as the credential's `auth.mcp_server_url` and
    # mcp_vault's idempotent replace matches on that string exactly, so
    # `…/mcp/` and `…/mcp` are two credentials for one server — a re-paste
    # would stack rather than replace. Observed live: request row held the
    # slashed form while the vault held the bare one.
    url = url.rstrip("/")
    origin = await _require_origin(runtime, auth, origin_context_id)
    agent_id, ma_agent = await _resolve_agent_uuid(
        runtime, auth, agent_name, expected_ma_agent_id, origin
    )
    await _require_mcp_replacement_allowed(
        runtime,
        auth,
        ma_agent=ma_agent,
        agent_id=agent_id,
        server_name=server_name,
        url=url,
        shares_token=True,
    )
    return await _mint_and_post(
        runtime,
        auth,
        kind="mcp",
        target=server_name,
        mcp_server_url=url,
        agent_id=agent_id,
        ma_agent=ma_agent,
        requester_platform_user_id=requester,
        agent_name=agent_name,
        purpose=f"connecting '{server_name}'",
        channel_id=channel_id,
        origin=origin,
        requested_work=_bounded_pending_task(pending_task, echoes=(agent_name, server_name)),
    )


async def _request_mcp_oauth_impl(
    runtime: McpRuntime,
    auth: AuthIdentity,
    *,
    agent_name: str,
    server_name: str,
    url: str,
    channel_id: str,
    pending_task: str | None = None,
    origin_context_id: str | None = None,
    expected_ma_agent_id: str | None = None,
) -> RequestCredentialResult:
    requester = _require_requestable_platform(auth)
    # OAuth only ever happens over TLS: the code and the tokens travel in the
    # browser and the callback, and no authorization server accepts a plain
    # http redirect target.
    if urlparse(url).scheme != "https":
        raise ToolError("an OAuth connection URL must be https")
    try:
        assert_public_host(url, what="connection URL")
    except McpUrlError as err:
        raise ToolError(str(err)) from err
    _reject_reserved_server(runtime, server_name=server_name, url=url)
    url = url.rstrip("/")
    origin = await _require_origin(runtime, auth, origin_context_id)
    agent_id, ma_agent = await _resolve_agent_uuid(
        runtime, auth, agent_name, expected_ma_agent_id, origin
    )
    await _require_mcp_replacement_allowed(
        runtime,
        auth,
        ma_agent=ma_agent,
        agent_id=agent_id,
        server_name=server_name,
        url=url,
        shares_token=False,
    )
    return await _mint_and_post(
        runtime,
        auth,
        kind="mcp_oauth",
        target=server_name,
        mcp_server_url=url,
        agent_id=agent_id,
        ma_agent=ma_agent,
        requester_platform_user_id=requester,
        agent_name=agent_name,
        purpose=f"connecting '{server_name}' with your account",
        channel_id=channel_id,
        origin=origin,
        requested_work=_bounded_pending_task(pending_task, echoes=(agent_name, server_name)),
    )


async def _watch_server_url(
    runtime: McpRuntime, auth: AuthIdentity, origin: TurnOriginRow, server: str
) -> tuple[str, BetaManagedAgentsAgent]:
    """The canonical URL `server` names: an https URL, or a server name on this agent."""
    ma_agent = await retrieve_agent(
        runtime.client,
        origin.responder_ma_agent_id,
        scope=resource_scope(tenant_id=str(auth.tenant_id)),
        records=runtime.session_factory,
    )
    if server.lower().startswith("https://"):
        return ascii_mcp_url(server), ma_agent
    attached = [item for item in ma_agent.mcp_servers if getattr(item, "name", None) == server]
    if len(attached) != 1 or server == DAIMON_SERVER_NAME:
        raise ToolError("This agent has no such server. Ask me to list its servers.")
    return ascii_mcp_url(str(getattr(attached[0], "url", ""))), ma_agent


def _owner_key_entry(server_url: str) -> PollableTool | None:
    """A watch-list entry on this exact URL that reads with each owner's own key."""
    for entry in load_watches_settings().pollable_tools:
        if (
            entry.credential == "owner"
            and entry.server != DAIMON_SERVER_NAME
            and same_ascii_mcp_url(entry.server, server_url)
        ):
            return entry
    return None


async def _request_watch_credential_impl(
    runtime: McpRuntime,
    auth: AuthIdentity,
    *,
    server: str,
    origin_context_id: str | None,
) -> RequestCredentialResult:
    requester = _require_requestable_platform(auth)
    if auth.platform != "discord":
        raise ToolError("This chat app can't collect a watch key yet.")
    if runtime.fernet is None:
        raise ToolError(
            "This Daimon cannot store keys yet, so no form was posted. "
            "Ask whoever runs this Daimon."
        )
    origin = refuse_helper(await require_turn_origin(runtime, auth, origin_context_id))
    if not origin.attended:
        raise ToolError("Ask for this in your own conversation with me.")
    named_url, ma_agent = await _watch_server_url(runtime, auth, origin, server)
    entry = _owner_key_entry(named_url)
    if entry is None:
        raise ToolError(
            "No watch here reads that server with your own key, so no form was posted. "
            "Ask an admin or an owner."
        )
    # The listed URL exactly, so the key is stored under the URL every poll uses.
    server_url = entry.server
    host = urlsplit(server_url).hostname or server_url
    return await _mint_and_post(
        runtime,
        auth,
        kind="watch_credential",
        target=host,
        mcp_server_url=server_url,
        agent_id=derive_agent_uuid(tenant_id=auth.tenant_id, ma_agent_id=str(ma_agent.id)),
        ma_agent=ma_agent,
        requester_platform_user_id=requester,
        agent_name=ma_agent.name,
        purpose=f"your watch key for {host}",
        channel_id=origin.thread_id,
        origin=origin,
        requested_work=None,
        changes_agent=False,
    )


class ForgetWatchCredentialResult(BaseModel):
    """Whether an owner's own watch key for one server was deleted."""

    model_config = ConfigDict(frozen=True)

    server_host: str
    forgotten: bool
    message: str


async def _forget_watch_credential_impl(
    runtime: McpRuntime,
    auth: AuthIdentity,
    *,
    server: str,
    origin_context_id: str | None,
) -> ForgetWatchCredentialResult:
    origin = refuse_helper(await require_turn_origin(runtime, auth, origin_context_id))
    if not origin.attended:
        raise ToolError("Ask for this in your own conversation with me.")
    server_url, _ = await _watch_server_url(runtime, auth, origin, server)
    async with runtime.session_factory.begin() as session:
        removed = await forget_watch_credential(
            session,
            tenant_id=auth.tenant_id,
            owner_account_id=auth.account_id,
            server_url=server_url,
        )
    host = urlsplit(server_url).hostname or server_url
    return ForgetWatchCredentialResult(
        server_host=host,
        forgotten=removed > 0,
        message=(
            f"Your key for {host} is deleted. Watches that used it pause at their next check."
            if removed
            else f"You had no saved key for {host}. Nothing changed."
        ),
    )


def register_credential_request_tools(mcp: FastMCP, runtime: McpRuntime) -> None:
    @mcp.tool(tags={"discord", "slack", "teams", "web"})  # pyright: ignore[reportArgumentType]
    async def request_agent_key(  # pyright: ignore[reportUnusedFunction]
        ctx: Context,
        agent_name: str,
        purpose: str,
        channel_id: Annotated[
            str,
            Field(description="Compatibility field; origin controls the posting destination."),
        ],
        origin_context_id: str,
        expected_ma_agent_id: str,
        key: Annotated[
            str | None,
            Field(
                description=(
                    "The exact key name (e.g. TOGGL_API_TOKEN). Pass it whenever the "
                    "person named or implied ONE key. Omit ONLY when they want to "
                    "upload a .env file holding several keys."
                )
            ),
        ] = None,
        pending_task: Annotated[str | None, Field(description=_PENDING_TASK_DESCRIPTION)] = None,
    ) -> RequestCredentialResult:
        """Give an agent an API key or token for any service: Toggl, OpenAI,
        Higgsfield, or a platform that just launched. Unknown services work too.

        Never accept secret values in chat; ask for rotation if pasted. One named key
        → pass `key`. To load, upload or import a whole `.env` file of several keys at
        once, omit it. For MCP credentials use ``request_mcp_token``; GitHub access
        uses ``github_connect``, never a token.

        Posts a card naming the agent and the key. Only the requester can open its
        private form; it expires in 30 minutes. Values never appear in chat. Anyone
        who talks to the agent can use added keys. Members can add new keys, including
        to built-in Daimon; replacing one a shared agent already has needs an admin.
        Pass the waiting task as `pending_task` so it resumes after the value is
        saved; call this before any clarifying question about that task, even when
        the task is underspecified."""
        return await _request_agent_key_impl(
            runtime,
            await _auth(ctx),
            agent_name=agent_name,
            key=key,
            purpose=purpose,
            channel_id=channel_id,
            pending_task=pending_task,
            origin_context_id=origin_context_id,
            expected_ma_agent_id=expected_ma_agent_id,
        )

    @mcp.tool(tags={"discord", "slack", "teams"})  # pyright: ignore[reportArgumentType]
    async def request_mcp_token(  # pyright: ignore[reportUnusedFunction]
        ctx: Context,
        agent_name: str,
        server_name: Annotated[
            str,
            Field(description="Connection name; reuse at a new URL replaces it (admin if shared)."),
        ],
        url: Annotated[
            str,
            Field(
                description="MCP endpoint URL accepting bearer authentication, e.g. https://mcp.example.com/mcp."
            ),
        ],
        channel_id: Annotated[
            str,
            Field(description="Compatibility field; origin controls the posting destination."),
        ],
        origin_context_id: str,
        expected_ma_agent_id: str,
        pending_task: Annotated[str | None, Field(description=_PENDING_TASK_DESCRIPTION)] = None,
    ) -> RequestCredentialResult:
        """Connect an agent such as research-bot to Linear through an MCP endpoint
        with a bearer token, not browser OAuth. GitHub repos use github_connect.
        For a server that only signs people in through a browser (Notion,
        Atlassian) use
        ``request_mcp_oauth`` instead; such servers reject a pasted key.
        Match supported authentication; an API key is not automatically an MCP token.

        Use ``attach_mcp_server`` for public servers without tokens. Never accept
        credentials in chat. Connecting requires an admin.
        This applies to new servers and replacements.

        Posts a requester-only card naming the agent and the server, opening a private
        form, expiring in 30 minutes. Submission attaches the server to the agent, not
        this session's toolset. Check tool availability before promising use here.
        Values never appear in chat; everyone talking to the agent can use the
        connection. Pass the waiting task as `pending_task` so it resumes after the
        value is saved."""
        return await _request_mcp_token_impl(
            runtime,
            await _auth(ctx),
            agent_name=agent_name,
            server_name=server_name,
            url=url,
            channel_id=channel_id,
            pending_task=pending_task,
            origin_context_id=origin_context_id,
            expected_ma_agent_id=expected_ma_agent_id,
        )

    @mcp.tool(tags={"discord", "slack", "teams"})  # pyright: ignore[reportArgumentType]
    async def request_mcp_oauth(  # pyright: ignore[reportUnusedFunction]
        ctx: Context,
        agent_name: str,
        server_name: Annotated[
            str,
            Field(description="Connection name; reuse at a new URL replaces it (admin if shared)."),
        ],
        url: Annotated[
            str,
            Field(
                description="MCP endpoint URL that signs people in through OAuth, e.g. https://mcp.notion.com/mcp."
            ),
        ],
        channel_id: Annotated[
            str,
            Field(description="Compatibility field; origin controls the posting destination."),
        ],
        origin_context_id: str,
        expected_ma_agent_id: str,
        pending_task: Annotated[str | None, Field(description=_PENDING_TASK_DESCRIPTION)] = None,
    ) -> RequestCredentialResult:
        """Connect an agent to an MCP server that signs people in through the browser,
        such as Notion or Atlassian. Each person connects their own account:
        the grant is theirs alone, and other members connect separately when asked.

        Use ``request_mcp_token`` for servers that take a pasted bearer token and
        ``attach_mcp_server`` for public servers. Members can use this on shared
        agents and built-in Daimon; repointing an existing server name at another
        URL needs an admin there.

        Posts a requester-only card; its button opens a private sign-in link that
        expires in ten minutes. Finishing sign-in stores the grant for that person
        and attaches the server to the agent, not this session's toolset. Check
        tool availability before promising use here. Pass the waiting task as
        `pending_task` so it resumes after the connection is made."""
        return await _request_mcp_oauth_impl(
            runtime,
            await _auth(ctx),
            agent_name=agent_name,
            server_name=server_name,
            url=url,
            channel_id=channel_id,
            pending_task=pending_task,
            origin_context_id=origin_context_id,
            expected_ma_agent_id=expected_ma_agent_id,
        )

    @mcp.tool(tags={"discord"})
    async def request_watch_credential(  # pyright: ignore[reportUnusedFunction]
        ctx: Context,
        origin_context_id: str,
        server: Annotated[
            str,
            Field(description="The server's https URL, or its name on this agent."),
        ],
    ) -> RequestCredentialResult:
        """Ask the person for their own read-only key for a server their watches check.

        Use it when create_watch says the tool reads with the owner's own key and none
        is saved. The server must be on this deployment's watch list with credential
        owner. Posts a card in this conversation; only the requester can open its
        private form, and it expires in 30 minutes. The key never appears in chat or in
        tool arguments. It is stored encrypted, used only by that person's own watches,
        and sent only to that exact server URL. It should be read-only: for example a
        read-scoped API key the person creates on that server. Sending a new key replaces
        the old one from the next check. Needs an attended conversation where watches run."""
        return await _request_watch_credential_impl(
            runtime, await _auth(ctx), server=server, origin_context_id=origin_context_id
        )

    @mcp.tool(tags={"discord"})
    async def forget_watch_credential(  # pyright: ignore[reportUnusedFunction]
        ctx: Context,
        origin_context_id: str,
        server: Annotated[
            str,
            Field(description="The server's https URL, or its name on this agent."),
        ],
    ) -> ForgetWatchCredentialResult:
        """Delete your own saved watch key for one server.

        Only ever deletes the caller's own key. Watches that read with it pause at their
        next check and their owner is told. Needs an attended conversation."""
        return await _forget_watch_credential_impl(
            runtime, await _auth(ctx), server=server, origin_context_id=origin_context_id
        )
