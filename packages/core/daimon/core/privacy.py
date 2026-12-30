"""Read-only snapshot of every daimon-side row that purge_account would remove.

Counterpart to `daimon.core.purge`: same FK-safe coverage, read-only. The
/privacy adapter renders this snapshot in the cascade-preview embed so the
user sees exactly what the subsequent `purge_account(...)` call will delete.
No Anthropic SDK calls — MA-side bodies, sessions, vault contents stay in
the Anthropic workspace and are not enumerated here.

Both count from `daimon.core.erasure.ERASABLE`, so a table purge erases is counted
here too. The schema-reflecting drift guard in `tests/test_privacy.py` checks every
account- or principal-keyed table has a disposition.

Scope of "every row": both this preview and the purge it mirrors are scoped to
the account's OWN principals. One residue class follows from that and is
documented in full under `daimon.core.purge`'s carve-outs — message_feedback
rows cast in a tenant where the person has no principal (a vote by a bystander
carries account_id = NULL and no principal is minted for it) are neither
previewed nor deleted by a run invoked from another tenant. The remediation is
guild-local and self-service: running this same privacy purge inside that guild
mints a principal there, which brings its (tenant, platform-user) key into
scope and erases those rows.
"""

from __future__ import annotations

import unicodedata
import uuid
from collections import Counter
from collections.abc import Callable, Collection, Iterable, Iterator, Mapping
from contextlib import contextmanager
from dataclasses import fields
from typing import TYPE_CHECKING, Final, NamedTuple

from daimon.core.db import read_only_snapshot
from daimon.core.db_transient import is_database_io_failure
from daimon.core.erasure import ERASABLE, subject_of
from daimon.core.errors import StoreError, UserFacingError
from daimon.core.stores import accounts as accounts_store
from daimon.core.stores import erasure_capture, erasure_work
from daimon.core.stores import github_links as github_links_store
from daimon.core.stores import mux_erasure as mux_erasure_store
from daimon.core.stores import watches as watches_store
from daimon.core.stores.domain import CliPrincipalRow, PlatformPrincipalRow
from daimon.core.turn.notices import provider_name
from mux.profiles import INLINE_REUSE, PERSISTENT_WORKSPACE
from pydantic import BaseModel, ConfigDict
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

if TYPE_CHECKING:
    from daimon.core.config import DoorServer, Settings


class PurgePreviewRow(BaseModel):
    """Per-category preview row: count plus a human-display example string."""

    model_config = ConfigDict(frozen=True)
    count: int
    # Human-display label; None when count == 0 or the category has no
    # human-meaningful label (principal_links, user_configs, account,
    # github_oauth_states set example=None at any count).
    example: str | None


class PurgePreview(BaseModel):
    """1:1 with PurgeReport categories — same FK-safe coverage as purge_account.

    `cli_principals` + `platform_principals` from PurgeReport are folded into
    `linked_principals` here for display. The drift-guard test maps every
    PurgeReport field to a PurgePreview target field; adding a new
    PurgeReport int without extending the mapping (and this model) breaks CI.
    """

    model_config = ConfigDict(frozen=True)
    linked_principals: PurgePreviewRow  # combined CLI + platform
    principal_links: PurgePreviewRow
    watches: PurgePreviewRow = PurgePreviewRow(count=0, example=None)
    routines: PurgePreviewRow
    user_configs: PurgePreviewRow
    account: PurgePreviewRow  # singular: 1 if row exists else 0
    user_skills: PurgePreviewRow
    github_connect_requests: PurgePreviewRow = PurgePreviewRow(count=0, example=None)
    github_connect_click_intents: PurgePreviewRow = PurgePreviewRow(count=0, example=None)
    github_user_links: PurgePreviewRow
    connector_tokens: PurgePreviewRow = PurgePreviewRow(count=0, example=None)
    gemini_records: PurgePreviewRow = PurgePreviewRow(count=0, example=None)
    selfhosted_operations: PurgePreviewRow = PurgePreviewRow(count=0, example=None)
    mcp_tokens: PurgePreviewRow
    slack_user_tokens: PurgePreviewRow
    slack_turn_contexts: PurgePreviewRow
    direct_message_conversations: PurgePreviewRow = PurgePreviewRow(count=0, example=None)
    dm_carry_overs: PurgePreviewRow = PurgePreviewRow(count=0, example=None)
    held_timers: PurgePreviewRow = PurgePreviewRow(count=0, example=None)
    tag_opt_outs: PurgePreviewRow = PurgePreviewRow(count=0, example=None)
    door_offers: PurgePreviewRow = PurgePreviewRow(count=0, example=None)
    company_data_changes: PurgePreviewRow = PurgePreviewRow(count=0, example=None)
    file_grants: PurgePreviewRow = PurgePreviewRow(count=0, example=None)
    dm_picks: PurgePreviewRow = PurgePreviewRow(count=0, example=None)
    dm_rules: PurgePreviewRow = PurgePreviewRow(count=0, example=None)
    dm_grant_users: PurgePreviewRow = PurgePreviewRow(count=0, example=None)
    credential_requests: PurgePreviewRow
    task_continuations: PurgePreviewRow = PurgePreviewRow(count=0, example=None)
    turn_outcomes: PurgePreviewRow = PurgePreviewRow(count=0, example=None)
    thread_sessions: PurgePreviewRow = PurgePreviewRow(count=0, example=None)
    switch_cards: PurgePreviewRow = PurgePreviewRow(count=0, example=None)
    long_job_cancel_audit: PurgePreviewRow = PurgePreviewRow(count=0, example=None)
    secret_shares: PurgePreviewRow = PurgePreviewRow(count=0, example=None)
    wizard_sessions: PurgePreviewRow
    message_feedback: PurgePreviewRow
    support_escalations: PurgePreviewRow
    support_requests_anonymized: PurgePreviewRow = PurgePreviewRow(count=0, example=None)
    support_person_limits: PurgePreviewRow = PurgePreviewRow(count=0, example=None)
    support_settlers_cleared: PurgePreviewRow = PurgePreviewRow(count=0, example=None)
    daimon_admins: PurgePreviewRow = PurgePreviewRow(count=0, example=None)
    agent_post_requesters: PurgePreviewRow = PurgePreviewRow(count=0, example=None)
    agent_chat_session_links: PurgePreviewRow = PurgePreviewRow(count=0, example=None)
    platform_user_names: PurgePreviewRow = PurgePreviewRow(count=0, example=None)
    away_statuses: PurgePreviewRow = PurgePreviewRow(count=0, example=None)
    teams_messages: PurgePreviewRow = PurgePreviewRow(count=0, example=None)
    microsoft_user_tokens: PurgePreviewRow = PurgePreviewRow(count=0, example=None)
    account_external_ids: PurgePreviewRow = PurgePreviewRow(count=0, example=None)
    pending_identity_links: PurgePreviewRow = PurgePreviewRow(count=0, example=None)
    access_policy_notes: PurgePreviewRow = PurgePreviewRow(count=0, example=None)
    github_user_access: PurgePreviewRow = PurgePreviewRow(count=0, example=None)
    routine_tool_approvals: PurgePreviewRow = PurgePreviewRow(count=0, example=None)
    prompt_rewrite_backups: PurgePreviewRow = PurgePreviewRow(count=0, example=None)
    connection_approvals: PurgePreviewRow = PurgePreviewRow(count=0, example=None)
    connection_shares: PurgePreviewRow = PurgePreviewRow(count=0, example=None)
    connection_consents: PurgePreviewRow = PurgePreviewRow(count=0, example=None)
    message_choices: PurgePreviewRow = PurgePreviewRow(count=0, example=None)
    lead_intakes: PurgePreviewRow = PurgePreviewRow(count=0, example=None)
    lead_named_holds: PurgePreviewRow = PurgePreviewRow(count=0, example=None)
    artifacts: PurgePreviewRow = PurgePreviewRow(count=0, example=None)
    artifact_mentions: PurgePreviewRow = PurgePreviewRow(count=0, example=None)
    web_people: PurgePreviewRow = PurgePreviewRow(count=0, example=None)
    web_admin_grants: PurgePreviewRow = PurgePreviewRow(count=0, example=None)
    monitored_events: PurgePreviewRow = PurgePreviewRow(count=0, example=None)
    workflows: PurgePreviewRow = PurgePreviewRow(count=0, example=None)
    ops_events: PurgePreviewRow = PurgePreviewRow(count=0, example=None)
    selfhosted_memories: PurgePreviewRow = PurgePreviewRow(count=0, example=None)
    personal_repo_memories: PurgePreviewRow = PurgePreviewRow(count=0, example=None)
    # Provider-neutral conversation state erased with the account (stores.mux_erasure),
    # one row per PurgeReport mux field.
    mux_slots: PurgePreviewRow = PurgePreviewRow(count=0, example=None)
    mux_binding_generations: PurgePreviewRow = PurgePreviewRow(count=0, example=None)
    mux_journal_sessions: PurgePreviewRow = PurgePreviewRow(count=0, example=None)
    mux_journal_events: PurgePreviewRow = PurgePreviewRow(count=0, example=None)
    mux_leases: PurgePreviewRow = PurgePreviewRow(count=0, example=None)
    mux_release_requests: PurgePreviewRow = PurgePreviewRow(count=0, example=None)
    mux_operations: PurgePreviewRow = PurgePreviewRow(count=0, example=None)
    host_call_cards: PurgePreviewRow = PurgePreviewRow(count=0, example=None)
    write_proofs: PurgePreviewRow = PurgePreviewRow(count=0, example=None)
    # What stays, so the confirmation can say so: conversations other people share with
    # the person (and the person's requests in them), and settlement records.
    retained_shared_conversations: PurgePreviewRow = PurgePreviewRow(count=0, example=None)
    retained_shared_operations: PurgePreviewRow = PurgePreviewRow(count=0, example=None)
    retained_accounting_records: PurgePreviewRow = PurgePreviewRow(count=0, example=None)
    retained_shared_provider_records: PurgePreviewRow = PurgePreviewRow(count=0, example=None)


#: What a person reads for each record an erasure removes them from: one, then many.
#: Fields with the same words are counted together. A `PurgePreview` field belongs here or
#: in `NOT_LISTED`; `tests/test_privacy.py` fails on one in neither.
HELD_LABELS: Final[Mapping[str, tuple[str, str]]] = {
    "linked_principals": ("linked account", "linked accounts"),
    "principal_links": ("link between your accounts", "links between your accounts"),
    "routines": ("routine", "routines"),
    "watches": ("page watch", "page watches"),
    "lead_intakes": ("lead intake", "lead intakes"),
    "lead_named_holds": ("held mail notice", "held mail notices"),
    "user_configs": ("saved settings", "saved settings"),
    "user_skills": ("skill you synced", "skills you synced"),
    "message_feedback": ("rating you gave a reply", "ratings you gave replies"),
    "support_escalations": ("help request you sent", "help requests you sent"),
    "support_settlers_cleared": ("help request you settled", "help requests you settled"),
    "support_requests_anonymized": ("help request limit record", "help request limit records"),
    "support_person_limits": ("help request limit record", "help request limit records"),
    "secret_shares": ("secret shared privately", "secrets shared privately"),
    "credential_requests": ("request for a key or sign-in", "requests for a key or sign-in"),
    "wizard_sessions": ("unfinished setup form", "unfinished setup forms"),
    "github_connect_requests": ("GitHub setup request", "GitHub setup requests"),
    "github_connect_click_intents": ("GitHub connect button", "GitHub connect buttons"),
    "github_user_links": ("linked GitHub account", "linked GitHub accounts"),
    "github_user_access": ("GitHub access check", "GitHub access checks"),
    "account_external_ids": ("linked outside account", "linked outside accounts"),
    "pending_identity_links": (
        "outside account waiting to be linked",
        "outside accounts waiting to be linked",
    ),
    "mcp_tokens": ("Daimon access token", "Daimon access tokens"),
    "connector_tokens": ("saved connector sign-in", "saved connector sign-ins"),
    "gemini_records": ("Gemini conversation record", "Gemini conversation records"),
    "selfhosted_operations": ("self-hosted retry record", "self-hosted retry records"),
    "slack_user_tokens": ("saved access token", "saved access tokens"),
    "slack_turn_contexts": ("temporary request record", "temporary request records"),
    "task_continuations": ("follow-up task", "follow-up tasks"),
    "turn_outcomes": ("reply record", "reply records"),
    "thread_sessions": ("conversation link", "conversation links"),
    "agent_chat_session_links": ("agent chat you started", "agent chats you started"),
    "switch_cards": ("pending model switch", "pending model switches"),
    "long_job_cancel_audit": ("record of a stopped long job", "records of stopped long jobs"),
    "direct_message_conversations": ("private conversation", "private conversations"),
    "dm_carry_overs": ("imported earlier conversation", "imported earlier conversations"),
    "held_timers": ("imported timer", "imported timers"),
    "tag_opt_outs": ("never-tag setting", "never-tag settings"),
    "door_offers": ("file or team lookup", "file or team lookups"),
    "company_data_changes": (
        "company data change from your app",
        "company data changes from your app",
    ),
    "file_grants": ("permission to edit a file", "permissions to edit a file"),
    "dm_picks": ("private conversation agent choice", "private conversation agent choices"),
    "dm_rules": ("private conversation routing rule", "private conversation routing rules"),
    "dm_grant_users": (
        "private conversation access entry",
        "private conversation access entries",
    ),
    "daimon_admins": ("Daimon admin grant", "Daimon admin grants"),
    "access_policy_notes": ("note on an access change", "notes on access changes"),
    "routine_tool_approvals": ("routine approval you decided", "routine approvals you decided"),
    "prompt_rewrite_backups": ("backup of text you wrote", "backups of text you wrote"),
    "connection_approvals": ("connection you said yes to", "connections you said yes to"),
    "connection_shares": (
        "connection or agent shared with you",
        "connections or agents shared with you",
    ),
    "connection_consents": (
        "permission to use your connections",
        "permissions to use your connections",
    ),
    "message_choices": ("private message setting", "private message settings"),
    "agent_post_requesters": ("post an agent made for you", "posts agents made for you"),
    "platform_user_names": ("remembered name", "remembered names"),
    "away_statuses": ("away status", "away statuses"),
    "teams_messages": ("message record", "message records"),
    "microsoft_user_tokens": ("saved Microsoft account", "saved Microsoft accounts"),
    "artifacts": ("artifact page", "artifact pages"),
    "artifact_mentions": (
        "mention on someone's artifact page",
        "mentions on other people's artifact pages",
    ),
    "web_people": ("web app profile", "web app profiles"),
    "web_admin_grants": ("web app admin role", "web app admin roles"),
    "mux_slots": ("saved conversation", "saved conversations"),
    "mux_journal_events": ("saved conversation message", "saved conversation messages"),
    "mux_journal_sessions": ("conversation upkeep record", "conversation upkeep records"),
    "mux_binding_generations": ("conversation upkeep record", "conversation upkeep records"),
    "mux_leases": ("conversation upkeep record", "conversation upkeep records"),
    "mux_release_requests": ("conversation upkeep record", "conversation upkeep records"),
    "mux_operations": ("conversation upkeep record", "conversation upkeep records"),
    "host_call_cards": ("approval request", "approval requests"),
    "write_proofs": ("signed approval record", "signed approval records"),
    "monitored_events": ("record admins can read", "records admins can read"),
    "workflows": ("workflow record", "workflow records"),
    "ops_events": ("failure record", "failure records"),
    "selfhosted_memories": ("personal memory file", "personal memory files"),
    "personal_repo_memories": (
        "personal repository memory",
        "personal repository memories",
    ),
}

#: The fields `held_lines` leaves out, each with its reason.
NOT_LISTED: Final[Mapping[str, str]] = {
    "account": "the account itself; the delete confirmation has its own line",
    "retained_shared_conversations": "stays; the confirmation says so under what is kept",
    "retained_shared_operations": "stays with the shared conversation",
    "retained_accounting_records": "stays; the confirmation says usage records are kept",
    "retained_shared_provider_records": "stays with the shared conversation",
}


def held_lines(
    preview: PurgePreview, *, bold: str = "", skip: Collection[str] = frozenset()
) -> list[str]:
    """The non-zero held-data categories outside ``skip``, one counted phrase each."""
    counts: dict[tuple[str, str], int] = {}
    for name, label in HELD_LABELS.items():
        row: PurgePreviewRow = getattr(preview, name)
        if row.count > 0 and name not in skip:
            counts[label] = counts.get(label, 0) + row.count
    return [
        one if one == many else f"{bold}{count}{bold} {one if count == 1 else many}"
        for (one, many), count in counts.items()
    ]


def cascade_lines(
    preview: PurgePreview,
    platform: str,
    *,
    bold: str = "**",
    code: str = "`",
    escape: Callable[[str], str] = str,
    app: str = "",
) -> list[str]:
    """The delete confirmation's "What will happen" lines, in each platform's markup.

    ``app`` names the chat app in the token and request-record lines, where it applies.
    """

    def n(row: PurgePreviewRow, singular: str) -> str:
        return f"{bold}{row.count}{bold} {singular if row.count == 1 else singular + 's'}"

    def ex(row: PurgePreviewRow) -> str:
        return f"{code}{escape(row.example or '—')}{code}"

    slack = f" {app}" if app else ""
    p = preview
    lines = {
        "linked_principals": (
            f"🔑 Remove {n(p.linked_principals, 'linked account')}, "
            f"for example {ex(p.linked_principals)}"
        ),
        "routines": f"⏰ Cancel {n(p.routines, 'routine')}",
        "principal_links": f"🔗 Remove {n(p.principal_links, 'link')} between your accounts",
        "user_configs": "⚙ Remove your saved settings",
        "user_skills": (
            f"🧰 Forget {n(p.user_skills, 'skill')} you synced, for example {ex(p.user_skills)}"
        ),
        "github_user_links": f"🔗 Unlink {n(p.github_user_links, 'GitHub account')}",
        "mcp_tokens": f"🎫 Delete {n(p.mcp_tokens, 'Daimon access token')}",
        "slack_user_tokens": (f"🔐 Delete {n(p.slack_user_tokens, f'saved{slack} access token')}"),
        "slack_turn_contexts": (
            f"💬 Delete {n(p.slack_turn_contexts, f'temporary{slack} request record')}"
        ),
        "direct_message_conversations": (
            "💬 Delete Daimon's saved data for "
            f"{n(p.direct_message_conversations, 'private conversation')}"
        ),
    }
    if platform == "teams":
        lines["microsoft_user_tokens"] = "🔌 Disconnect your Microsoft account"
    else:
        lines["mux_slots"] = (
            f"💬 Delete Daimon's copy of {n(p.mux_slots, 'saved conversation')}, with its messages"
        )
    shown = [line for name, line in lines.items() if getattr(p, name).count > 0]
    # Some of these records stay for others and only lose the person, so not "delete".
    if rest := held_lines(p, bold=bold, skip=lines):
        shown.append(f"🧹 Clear your data from {', '.join(rest)}")
    if p.account.count > 0:
        shown.append("🪪 Remove your account")
    return shown


def summary_line(preview: PurgePreview) -> str:
    """The non-zero held-data categories, comma-joined, for the privacy panels."""
    parts = held_lines(preview)
    return ", ".join(parts) if parts else "nothing listed here"


PRIVACY_TITLE: Final[str] = "🔒 Your data"
DELETE_PAUSED: Final[str] = (
    "Deleting your account is paused during the event.\n\n"
    "Ask the team running Daimon if you need it deleted now."
)


class LegalLinks(NamedTuple):
    """The deployment's own legal pages; `terms` is None until the operator sets one."""

    privacy: str
    terms: str | None


def legal_links(settings: Settings) -> LegalLinks:
    """Where every surface sends people for the policy and the terms.

    One rule for the web app and each chat platform's privacy panel: the
    privacy link is always there, the terms link only when
    `DAIMON_TERMS_URL` is set.
    """
    return LegalLinks(
        privacy=str(settings.privacy_policy_url),
        terms=None if settings.terms_url is None else str(settings.terms_url),
    )


MONITORED_LINE: Final[str] = "Admins can read your conversations with the agents they monitor."

#: The other providers that store what an agent running on them is sent.
_OPENAI: Final[str] = PERSISTENT_WORKSPACE.provider
_GEMINI: Final[str] = INLINE_REUSE.provider
_OTHER_PROVIDERS: Final[tuple[str, ...]] = (_OPENAI, _GEMINI)


def _other_providers_text(providers: Iterable[str]) -> str | None:
    """The enabled other providers as "OpenAI and Gemini"; None when there are none."""
    chosen = set(providers)
    named = [provider_name(key) for key in _OTHER_PROVIDERS if key in chosen]
    return " and ".join(named) if named else None


async def account_other_providers(
    sm: async_sessionmaker[AsyncSession], *, account_id: uuid.UUID
) -> tuple[str, ...]:
    """The providers besides Anthropic the account's tenant can use."""
    from daimon.core.stores.access_policy import configured_providers

    async with sm() as session:
        account = await accounts_store.get_account(session, account_id)
        if account is None:
            return ()
        providers = await configured_providers(session, tenant_id=account.tenant_id)
    return tuple(p for p in _OTHER_PROVIDERS if p in providers)


def privacy_lines(
    display_name: str, providers: Iterable[str] = (), *, monitored: bool = False
) -> tuple[str, ...]:
    """The privacy panel's lines: what the deployment keeps, what the providers keep and,
    when admins monitor an agent in the workspace (`monitoring.monitors_any`), that they can
    read it.

    `providers` are the other providers an admin turned on; each is named, since an
    agent that runs on one sends it the conversation. The categories behind the lines
    are the privacy policy's, one button away.
    """
    others = _other_providers_text(providers)
    lines = (
        f"{display_name} stores your linked accounts, routines and settings. "
        "Saved GitHub keys are encrypted.",
        "Anthropic stores your agents and their conversations."
        + (f" {others} also stores them for agents that run there." if others else ""),
    )
    return (*lines, MONITORED_LINE) if monitored else lines


def delete_scope_lines(display_name: str, providers: Iterable[str] = ()) -> tuple[str, str]:
    """What Delete removes and what it leaves, true to `purge_account`.

    The purge deletes the deployment's own rows about the account and, upstream,
    tries to delete every Managed Agents session tagged with it (the
    conversations it started); that upstream delete can fail, so the confirm
    promises only the attempt. OpenAI sessions get the same attempt; Gemini keeps
    its stored interactions for its own retention. Shared agents and their memory stay;
    see the carve-outs in `daimon.core.purge`.
    """
    chosen = set(providers)
    elsewhere = ""
    if _OPENAI in chosen:
        elsewhere += " It tries the same at OpenAI."
    if _GEMINI in chosen:
        elsewhere += " Gemini conversations stay with Google for its own retention period."
    return (
        f"This deletes {display_name}'s records about you and tries to delete your "
        "conversations stored at Anthropic." + elsewhere,
        "Shared agents and their memory stay, and other people may keep using them.",
    )


RECEIVER_DELETE_SCOPE: Final[str] = (
    "Connected servers may also have records about your account, such as sign-ins, links and "
    "search receipts. Deletion requests to those servers may finish later. "
    "Copied messages and files follow their original sources."
)
RECEIVER_DELETE_RECEIPT: Final[str] = (
    "Requests to delete your account records on connected servers were saved. "
    "This receipt confirms local deletion only. You don't need to submit the request again."
)


PRIVACY_READ_FAILED: Final[str] = (
    "Something went wrong on our side.\n\nTry again. If it keeps happening, tell an admin."
)

RECEIVER_PREVIEW_FAILED: Final[str] = (
    "I couldn't check which connected servers would receive deletion requests. Please try again."
)

DELETION_RESULT_UNAVAILABLE: Final[str] = (
    "I couldn't get the result of this deletion. "
    "Please check with the person who runs this service before trying again."
)


class PrivacyReadFailed(UserFacingError):
    """An account-deletion read failed before a deletion decision."""


@contextmanager
def privacy_read(message: str = PRIVACY_READ_FAILED) -> Iterator[None]:
    try:
        yield
    except Exception as error:
        if not isinstance(error, StoreError) and not is_database_io_failure(error):
            raise
        raise PrivacyReadFailed(message) from error


async def deletion_scope(
    sm: async_sessionmaker[AsyncSession],
    *,
    account_id: uuid.UUID,
    doors: tuple[DoorServer, ...],
    display_name: str,
    providers: Iterable[str] = (),
) -> tuple[str, ...]:
    scope = delete_scope_lines(display_name, providers)
    try:
        async with read_only_snapshot(sm) as session:
            account = await accounts_store.get_account(session, account_id)
            if account is None:
                return scope
            subject = await subject_of(session, account_id)
            routes = await erasure_capture.routes_for_tenants(
                session, tenant_ids=subject.tenant_ids | {account.tenant_id}, doors=doors
            )
            preserved = await erasure_work.for_account(session, account_id=account_id)
    except Exception as error:
        if not isinstance(error, (StoreError, ValueError)) and not is_database_io_failure(error):
            raise
        raise StoreError(RECEIVER_PREVIEW_FAILED) from error
    return (*scope, RECEIVER_DELETE_SCOPE) if preserved or any(routes.values()) else scope


def _place_name_key(name: str) -> str:
    """Compare place names without changing the displayed spelling."""
    visible = "".join(
        c
        for c in name
        if c.isspace()
        or (
            unicodedata.category(c) not in {"Cc", "Cf"}
            and c not in "\u034f\u180b\u180c\u180d\u180f"
            and not "\ufe00" <= c <= "\ufe0f"
            and not "\U000e0100" <= c <= "\U000e01ef"
        )
    )
    return " ".join(unicodedata.normalize("NFKC", visible).split()).casefold()


def place_names(names: Mapping[uuid.UUID, str], *, unnamed: str = "") -> dict[uuid.UUID, str]:
    """Each workspace's name for a deletion screen, one that no other place there has.

    Names that look alike get a short reference, and so does a place with no name, after
    `unnamed`.
    """
    keys = {tenant_id: _place_name_key(name) for tenant_id, name in names.items()}
    seen = Counter(keys.values())
    shown: dict[uuid.UUID, str] = {}
    for tenant_id, key in keys.items():
        name = names[tenant_id].strip() if key else unnamed
        reference = f"#{tenant_id.hex[:8]}" if not key or seen[key] > 1 else ""
        shown[tenant_id] = f"{name} {reference}".strip()
    return shown


async def account_tenants(session: AsyncSession, account_id: uuid.UUID) -> frozenset[uuid.UUID]:
    """Every workspace `purge_account` erases this account from; none when it is gone."""
    account = await accounts_store.get_account(session, account_id)
    if account is None:
        return frozenset()
    return frozenset((await subject_of(session, account_id)).tenant_ids | {account.tenant_id})


def _format_platform_principal(p: PlatformPrincipalRow) -> str:
    # The id alone: the panel must not name a chat app other than the one it is shown on.
    return p.external_id


def _format_cli_principal(p: CliPrincipalRow) -> str:
    return f"CLI:os_user={p.os_user}"


def _format_linked_principals_example(
    cli_list: list[CliPrincipalRow], pp_list: list[PlatformPrincipalRow]
) -> str | None:
    """Enumerate ALL linked principals comma-joined; None when both lists empty."""
    parts: list[str] = []
    for pp in pp_list:
        parts.append(_format_platform_principal(pp))
    for cli in cli_list:
        parts.append(_format_cli_principal(cli))
    return ", ".join(parts) if parts else None


async def collect_purge_preview(
    *,
    sm: async_sessionmaker[AsyncSession],
    account_id: uuid.UUID,
) -> PurgePreview:
    """Read-only snapshot of what `purge_account(account_id=...)` would remove.

    No Anthropic SDK calls. No mutation. Counts each `ERASABLE` entry purge erases,
    plus the hand-written watches, mux state, account row and GitHub user.
    """
    async with sm() as session:
        subject = await subject_of(session, account_id)
        cli_list, pp_list = list(subject.cli), list(subject.platform)
        rows: dict[str, PurgePreviewRow] = {}
        for entry in ERASABLE:
            if entry.count is None:
                continue
            n = await entry.count(session, subject)
            example = await entry.example(session, subject) if entry.example and n else None
            rows[entry.key] = PurgePreviewRow(count=n, example=example)
        mux = await mux_erasure_store.inventory(
            session, account_id=account_id, principal_ids=[p.id for p in subject.principals]
        )
        for prefix, counts in (("mux_", mux.erased), ("retained_", mux.retained)):
            for f in fields(counts):
                rows[prefix + f.name] = PurgePreviewRow(count=getattr(counts, f.name), example=None)
        account = int(await accounts_store.account_exists(session, account_id=account_id))
        orphaned = await github_links_store.count_users_orphaned_by_account_delete(
            session, account_id=account_id
        )
        watches = await watches_store.count_for_account(session, account_id=account_id)
    return PurgePreview(
        **rows,
        linked_principals=PurgePreviewRow(
            count=len(cli_list) + len(pp_list),
            example=_format_linked_principals_example(cli_list, pp_list),
        ),
        account=PurgePreviewRow(count=account, example=None),
        github_user_links=PurgePreviewRow(count=orphaned, example=None),
        watches=PurgePreviewRow(count=watches, example=None),
    )
