"""Durable intake application coordinator; provider I/O is supplied through ports."""

from __future__ import annotations

import contextlib
import hashlib
import json
import re
import traceback
from collections.abc import Awaitable, Callable, Sequence
from contextlib import AbstractAsyncContextManager
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from itertools import zip_longest
from time import monotonic
from typing import Final, Protocol
from uuid import UUID

import httpx
import structlog
from daimon.core.content_free_logs import declare_safe
from daimon.core.db_transient import database_failure_passes, sqlstate
from daimon.core.lead_intake import (
    NOT_IN_MAIL,
    PROVIDER_NOTICE,
    ROUTE_CLOSED,
    SENT_ELSEWHERE,
    TEXT_LIMIT,
    TOO_LONG,
    UNREAD_MAIL_PART,
    CapturedRoute,
    DraftClassification,
    HeldKind,
    IntakeBusy,
    IntakeConfig,
    IntakePolicy,
    IntakeRecord,
    IntakeResolution,
    IntakeRoute,
    LeadClassification,
    LeadDraft,
    LeadEvidence,
    LeadSource,
    LeadSourceKind,
    LeadSubmission,
    NamedHoldReceipt,
    captured_here,
    delivered_here,
    dossier_content,
    draft_source,
    follow_up_content,
    is_follow_up,
    joining_address,
    lead_thread_title,
    named_in_mail,
    one_line,
    rejected_text,
    research_domain,
    sanitize_research,
    split_dossier,
    tied_to_mail,
    verify_lead_evidence,
)
from daimon.core.lead_intake_access import (
    LeadReadTarget,
    actual_thread_id,
    discovery_target,
    joinable,
    read_target,
)
from daimon.core.lead_intake_execution import WorkflowExecution
from daimon.core.lead_source import EmailAttachment, is_provider_account_notice
from daimon.core.stores.lead_intake import (
    DecidedElsewhere,
    IntakeStore,
    PolicyChanged,
    SettledElsewhere,
    StepNotEnded,
)
from pydantic import BaseModel, ConfigDict, Field, ValidationError

log = structlog.get_logger()


class VerifiedSource(BaseModel):
    model_config = ConfigDict(hide_input_in_errors=True)
    source: LeadSource
    text: str
    recipients: tuple[str, ...] = ()
    attachments: tuple[EmailAttachment, ...] = ()
    has_unread_part_to_hold: bool = Field(default=False, exclude=True)
    # Reconstructed headers/text only; attachments are never retained.
    raw: str | None = None
    #: The outer From name and address and the Subject, from the headers; empty for Discord.
    sender_name: str = ""
    sender_address: str = ""
    subject: str = ""
    #: A lead intake workflow step's receipt that it read this mail; `lead_intake_decide`
    #: takes it, so no step decides a mail it never read. None on every other path.
    read: str | None = None


class ReviewRequired(Exception):
    """A human must select records or reconcile an uncertain write."""


class DealWaiting(Exception):
    """Another tool makes this lead's deal from its post, and has not yet; retry later."""


#: How long a lead waits for another tool's deal before a person is asked.
DEAL_WAIT = timedelta(hours=1)


#: The sentence the agent gets for a refused submit, by its recorded reason.
_REFUSALS: dict[str, str] = {
    "message_id_required": "Give the Gmail message id from lead_intake_resume in `message_id`.",
    "classification_unknown": (
        "Set classification to consulting, project, other or needs_person, then submit again."
    ),
    "lead_dossier_required": (
        "A lead needs `opportunity_description` and `thread_content`, the dossier for its "
        "thread; submit it again with both."
    ),
    "source_identity_mismatch": (
        "That message id is not the mail the service read; use the id lead_intake_resume gave."
    ),
    "source_invalid": "That message id cannot be right; use the id lead_intake_resume gave.",
    "route_unknown": (
        "That route is not set up; use a route the routine's instructions name, or submit "
        "the mail as needs_person."
    ),
    "draft_invalid": "The draft has the wrong form. Send it as the tool describes.",
    "source_before_activation": "This mail is older than lead intake's start; leave it.",
    "mail_already_settled": (
        "This mail has already been handled or has expired. Do not submit it again."
    ),
    # One sentence whatever check refused, so a step learns nothing about why.
    "workflow_not_authorized": (
        "Lead intake refused this call. A workflow's step only reads and decides the mail"
        " its item names, with the step id its brief gives, and only in a live run of the"
        " workflow lead intake is bound to, run as that workflow's owner while it is on. If"
        " your call named your own mail and step, stop here and say lead intake refused this"
        " run."
    ),
    "lead_intake_agent_or_tenant_mismatch": (
        "This agent is not the one lead intake is set up with in this server, so it cannot"
        " use lead intake. Stop here, and ask an admin to run this with lead intake's agent."
    ),
    "explicit_author_registration_required": (
        "A registered lead needs its author's own message that starts with "
        "\u201cregister this lead\u201d."
    ),
    "routine_not_authorized": (
        "This run is not lead intake's routine, so it cannot use lead intake; tell the"
        " routine's owner."
    ),
    # Who may use lead intake, and from where.
    "lead_intake_requires_authenticated_discord_chat": (
        "Lead intake works only for a person in its server, through its own agent,"
        " so it cannot act here. Stop here."
    ),
    "lead_intake_not_configured": "Lead intake is not set up here. Ask an admin to set it up.",
    "intake_not_configured": "Lead intake is not set up here. Ask an admin to set it up.",
    "actor_account_revoked": (
        "The Daimon account this acts for was removed, so lead intake cannot act for it. Ask"
        " an admin."
    ),
    "execution_session_grant_required": (
        "Lead intake acts only in a conversation with its agent, or in its own routine or"
        " workflow. Ask there instead."
    ),
    "attended_execution_origin_required": (
        "Lead intake acts only in a conversation a person is having with its agent. Ask"
        " there instead."
    ),
    "invoker_not_allowed": (
        "The person this acts for may not use Daimon in this server. Ask an admin to let them."
    ),
    "intake_actor_not_admitted": (
        "The person this acts for may not use lead intake. Ask an admin to check who may."
    ),
    "isolated_source_export_denied": (
        "Lead intake does not act from a sealed room. Ask from a room that is not sealed."
    ),
    "source_export_denied": (
        "This room's rules keep its messages out of lead intake. Ask an admin, or register"
        " the lead from another room."
    ),
    "manual_source_channel_required": (
        "A lead registered by hand needs the channel or thread its message is in. Give it."
    ),
    "human_resolution_approval_required": (
        "Resolving a lead needs a person's approval in this conversation first. Ask them,"
        " then try again."
    ),
    "sales_resolver_or_core_role_required": (
        "Only someone lead intake lets resolve sales leads, or a core member, may resolve a"
        " lead. Ask one of them."
    ),
    # The chat app did not answer: another try may pass.
    "membership_unavailable": "The chat app did not answer just now. Call the tool again shortly.",
    "write_facts_unknown": "The chat app did not answer just now. Call the tool again shortly.",
    # Who may read a lead (`authorize_lead_read`).
    "sales_queue_read_denied": (
        "You may not read the sales channel's leads. Ask an admin for access to that channel."
    ),
    "sales_channel_required": (
        "Lead intake's sales channel is not set up as it needs. Ask an admin to check it."
    ),
    "restricted_sales_channel_required": (
        "Lead intake's sales channel is not set up as it needs. Ask an admin to check it."
    ),
    "sales_channel_history_required": (
        "Lead intake's sales channel is not set up as it needs. Ask an admin to check it."
    ),
    "dossier_thread_mismatch": (
        "You may not read this lead's thread. Ask someone in that thread, or an admin."
    ),
    "dossier_thread_history_required": (
        "You may not read this lead's thread. Ask someone in that thread, or an admin."
    ),
    "dossier_thread_membership_required": (
        "You may not read this lead's thread. Ask someone in that thread, or an admin."
    ),
    "held_kind_invalid": (
        "Use `held_kind` exactly as the tool lists it and only with classification needs_person,"
        " or leave it out, then decide again."
    ),
    "intake_not_found": "That lead does not exist, or it was deleted.",
    "intake_erased_or_expired": "That lead does not exist, or it was deleted.",
    # Resolving a lead (`lead_intake_resolve`): what to change in the resolution.
    "intake_not_resolvable": (
        "This lead is not waiting for a person, so there is nothing to resolve."
    ),
    "conflicting_resolution": (
        "Give either a deal_id or separate_opportunity_confirmed, not both."
    ),
    "conflicting_discord_resolution": (
        "Give either the id of the lead's post or the confirmation that it has no post, not both."
    ),
    "uncertain_starter_required": (
        "This lead's post is not in doubt, so leave the post's id and the confirmation"
        " that it has no post out."
    ),
    "invalid_starter_selection": (
        "That message is not this lead's post. Give the id of the post lead intake made."
    ),
    "absence_requires_ten_minutes": (
        "The post may still appear. Wait ten minutes from when it was sent, then try again."
    ),
    "starter_candidates_require_selection": (
        "A post that may be this lead's exists. Give that post's id instead."
    ),
    "recover_uncertain_create_first": (
        "A CRM record of this lead is still in doubt. Run lead_intake_resume for this lead"
        " first, then resolve it."
    ),
    "completed_identity_immutable": (
        "This lead already has that CRM record; another one cannot replace it."
    ),
}
#: The agent's sentence for any refusal code without one of its own: what happened, and who
#: can help. The code itself goes to the log, never to the agent.
REFUSED_OTHERWISE: Final = "Lead intake could not do this. Stop here, and ask an admin to check it."
#: Every read a channel or agent rule refused (`lead_read_<reason>`, `_require_rule`).
READ_RULE_REFUSED: Final = (
    "Daimon's rules for this channel or agent do not let this lead be read from here. Ask"
    " from the lead's own channel, or ask an admin."
)
#: A refusal raised as a bare code: lowercase words joined by `_` (`sales_queue_read_denied`).
_CODE: Final = re.compile(r"[a-z][a-z0-9]*(?:_[A-Za-z0-9]+)+")
#: Reason codes the submit path raises as an exception's whole text. Only these are kept as
#: they are: any other text is recorded by its type, so no mail or provider text is kept.
_KNOWN_CODES: frozenset[str] = frozenset(
    {
        "actor_account_revoked",
        "attended_execution_origin_required",
        "configured_mailbox_mismatch",
        "dossier_thread_mismatch",
        "execution_session_grant_required",
        "intake_actor_not_admitted",
        "intake_not_configured",
        "invoker_not_allowed",
        "isolated_source_export_denied",
        "lead_intake_agent_or_tenant_mismatch",
        "lead_intake_not_configured",
        "lead_intake_requires_authenticated_discord_chat",
        "mailbox_mismatch",
        "manual_source_channel_required",
        "membership_unavailable",
        "policy_changed",
        "message_mismatch",
        "restricted_sales_channel_required",
        "sales_channel_required",
        "sales_queue_read_denied",
        "source_channel_mismatch",
        "source_export_denied",
        "source_guild_mismatch",
        "tenant_mismatch",
        "unexpired_discovery_required",
        "write_facts_unknown",
    }
)


_HELD_ONLY_CODES: Final = frozenset(
    {"mail_hold_undeliverable", "policy_changed", "held_kind_invalid"}
)


declare_safe(
    frozenset(_REFUSALS)
    | _KNOWN_CODES
    | _HELD_ONLY_CODES
    | {
        "lead_intake.submit_refused",
        "lead_intake.refused",
        "lead_intake.failure_not_recorded",
        "lead_intake.step_read_failed",
    }
)

NOT_TAKEN: Final = (
    "Lead intake could not take this mail just now, and the mail stays undecided for the next run."
)
NOT_TAKEN_RECORDED: Final = (
    "Lead intake could not take this mail just now; this is recorded, and the mail stays undecided"
    " for the next run."
)
FIXED_SENTENCES: Final[frozenset[str]] = frozenset(_REFUSALS.values()) | {
    REFUSED_OTHERWISE,
    READ_RULE_REFUSED,
    NOT_TAKEN,
    NOT_TAKEN_RECORDED,
}


class SubmitRefused(Exception):
    """A submit that stored nothing. Its `code` is recorded; the agent gets `sentence`.
    `passing`: a provider, the network or a check failed for now, so another try may pass.
    Anything else would fail every try; `access` says whether only an admin can change it."""

    def __init__(
        self,
        code: str,
        *,
        recorded: bool = True,
        fields: tuple[str, ...] = (),
        passing: bool = False,
        access: bool = False,
    ) -> None:
        self.code = code
        self.passing = passing
        self.access = access
        if fields:
            self.sentence = (
                f"These draft fields have the wrong form: {', '.join(fields)}. Send them as the "
                "tool describes, then submit again."
            )
        else:
            self.sentence = _REFUSALS.get(code, NOT_TAKEN_RECORDED if recorded else NOT_TAKEN)
        super().__init__(self.sentence)


def refusal_sentence(message: str, *, recorded: bool) -> str:
    """The agent's sentence for a refusal: a reason code's sentence, else `message` itself."""
    if message in _KNOWN_CODES or message in _REFUSALS:
        return SubmitRefused(message, recorded=recorded).sentence
    return message


def refusal_words(text: str) -> str | None:
    """What the agent reads for an error whose whole text is a bare refusal code: the code's
    own sentence, a read rule's, else `REFUSED_OTHERWISE`. None for any other text, which is
    not a code."""
    if not _CODE.fullmatch(text):
        return None
    if text in _REFUSALS:
        return _REFUSALS[text]
    return READ_RULE_REFUSED if text.startswith("lead_read_") else REFUSED_OTHERWISE


def failure_code(exc: BaseException) -> str:
    """A reason code for `exc` that holds no provider body, mail text or secret."""
    if isinstance(exc, SubmitRefused):
        return exc.code
    text = str(exc)
    if text in _KNOWN_CODES or text in _REFUSALS:
        return text
    if text in _MEMBER_REFUSALS:
        return _MEMBER_REFUSALS[text]
    status = getattr(getattr(exc, "response", None), "status_code", None)
    if isinstance(status, int):  # httpx: Gmail, HubSpot
        return f"provider_http_{status}"
    status = getattr(exc, "status", None)
    if isinstance(status, int):  # discord.py and aiohttp
        return f"discord_http_{status}"
    return f"error_{type(exc).__name__}"[:80]


class FailedForNow(Exception):
    """A check that could not be made now (a store or a provider did not answer): another
    try may pass. Raise it, or a subclass, rather than a refusal."""


#: Known codes that pass with a moment's wait rather than refuse.
_PASSING_CODES: frozenset[str] = frozenset({"membership_unavailable", "write_facts_unknown"})
#: Failures that pass, by the name of a class they are or inherit from: aiohttp's network
#: errors (DNS included) and the database's lost connections, never a query's own mistake
#: (asyncpg's `InterfaceError` is mostly those). Core imports neither.
_PASSING_CLASSES: frozenset[str] = frozenset(
    {
        "ClientConnectionError",
        "ClientPayloadError",
        "PostgresConnectionError",
        "CannotConnectNowError",
        "ConnectionDoesNotExistError",
    }
)
#: How many leads `research_due` reads a page, and how many pages at most.
RESEARCH_PAGE: Final = 100
RESEARCH_PAGES: Final = 10
#: The Discord tools' refusals of a member, by their words, and the code each is kept as.
_MEMBER_REFUSALS: dict[str, str] = {
    "caller is not a member of this guild": "discord_not_member",
}
_TOKEN_HOST = "oauth2.googleapis.com"
#: httpx's failures of the network itself; its protocol errors would fail every try.
_HTTPX_PASSING = (httpx.TimeoutException, httpx.NetworkError, httpx.RemoteProtocolError)


def passing_failure(exc: BaseException) -> bool:
    """A failure another try may not meet: a provider's 429 or 5xx, the network, or a check
    that failed for now. Anything else (a permission, a rule, a 401, 403 or 404, an error
    that happens the same way every time) would fail every try."""
    if isinstance(exc, SubmitRefused):
        return exc.passing
    if isinstance(exc, FailedForNow) or str(exc) in _PASSING_CODES:
        return True
    status = getattr(getattr(exc, "response", None), "status_code", None)
    if not isinstance(status, int):
        status = getattr(exc, "status", None)
    if isinstance(status, int):
        return status == 429 or status >= 500
    if isinstance(exc, (*_HTTPX_PASSING, TimeoutError, ConnectionError)):
        return True
    if getattr(exc, "connection_invalidated", False) is True:
        return True
    # The database rule every path shares decides first: a code that would fail every try
    # (a protocol violation among them) never passes.
    if database_failure_passes(exc):
        return True
    if sqlstate(exc) is not None:
        return False
    # SQLAlchemy's adapter keeps the driver's own error as its cause.
    orig = getattr(exc, "orig", None)
    kinds = [
        *type(exc).__mro__,
        *type(orig).__mro__,
        *type(getattr(orig, "__cause__", None)).__mro__,
    ]
    return any(kind.__name__ in _PASSING_CLASSES for kind in kinds)


def access_refusal(exc: BaseException) -> bool:
    """A refusal about who may act (a permission, a channel rule, a known access code, a
    provider's 401 or 403), which only an admin can change; other lasting failures are not."""
    if isinstance(exc, SubmitRefused):
        return exc.access
    text = str(exc)
    if isinstance(exc, PermissionError) or text in _KNOWN_CODES - _PASSING_CODES:
        return True
    if text in _MEMBER_REFUSALS:  # the owner left the server
        return True
    status = getattr(getattr(exc, "response", None), "status_code", None)
    if isinstance(status, int) and 400 <= status < 500 and _token_refused(exc):
        return True  # a revoked or expired grant: Google answers 400 invalid_grant
    if not isinstance(status, int):
        status = getattr(exc, "status", None)
    return status in (401, 403)


def _token_refused(exc: BaseException) -> bool:
    """Google's token endpoint refused the mailbox's grant."""
    request = getattr(exc, "request", None)
    url = getattr(request, "url", None)
    return getattr(url, "host", None) == _TOKEN_HOST


def failure_frames(exc: BaseException) -> list[str]:
    """Where `exc` was raised, as file:line:function, with no message: it can hold mail."""
    return [
        f"{frame.filename.rsplit('/', 1)[-1]}:{frame.lineno}:{frame.name}"
        for frame in traceback.extract_tb(exc.__traceback__)[-6:]
    ]


def parse_draft(raw: object) -> LeadDraft:
    """The draft from a tool's raw argument; a wrong form raises `SubmitRefused`.

    The refusal names the fields that are wrong, never their values.
    """
    if isinstance(raw, str):
        try:
            raw = json.loads(raw)
        except ValueError:
            raise SubmitRefused("draft_invalid", fields=("draft",)) from None
    try:
        return LeadDraft.model_validate(raw)
    except ValidationError as exc:
        fields = tuple(dict.fromkeys(".".join(map(str, e["loc"])) or "draft" for e in exc.errors()))
        raise SubmitRefused("draft_invalid", fields=fields[:8]) from None


def source_hint(raw: object, mailbox: str) -> LeadSource | None:
    """The mail a raw draft names, for recording its refusal; None when it names none."""
    try:
        return draft_source(LeadDraft.model_validate(raw), mailbox)
    except (ValidationError, ValueError, TypeError):
        pass
    message = raw.get("message_id") if isinstance(raw, dict) else None  # pyright: ignore[reportUnknownMemberType,reportUnknownVariableType]
    if not (isinstance(message, str) and 0 < len(message.strip()) <= 200):
        return None
    try:
        return LeadSource(kind=LeadSourceKind.GMAIL, mailbox=mailbox, message_id=message.strip())
    except ValidationError:  # an intake with no Gmail mailbox
        return None


def _routine_run(provenance: tuple[UUID, UUID] | None) -> UUID | None:
    """The fire a routine's call belongs to; None for a workflow run's lane, not judged."""
    if provenance is None or isinstance(provenance, WorkflowExecution):
        return None
    return provenance[1]


def _refuses_writing(exc: BaseException) -> bool:
    """Whether `exc` refuses a write: a permission or a channel rule (raised as a
    `PermissionError`), or a provider's refusal (401, 403, 404). Anything else passes."""
    status = getattr(exc, "status", None)
    return isinstance(exc, PermissionError) or (
        isinstance(status, int) and status in (401, 403, 404)
    )


def _routed_channel(record: IntakeRecord) -> str | None:
    """The channel a routed enquiry was captured for; None for the sales channel."""
    return record.destination.channel_id if record.route and record.destination else None


def _enquirer_key(email: str) -> str:
    """The lock key for one sender's mails; the address itself never leaves the process."""
    return "enquirer:" + hashlib.sha256(email.strip().casefold().encode()).hexdigest()


def _with_mentions(content: str, route: IntakeRoute | None) -> str:
    content = content.strip()
    if route is None or not route.notifier_user_ids:
        return content
    return " ".join(f"<@{user}>" for user in route.notifier_user_ids) + "\n\n" + content


class EffectRequest(BaseModel):
    step: str
    key: str
    payload: dict[str, str]


class IntakePorts(Protocol):
    def replay_safe(self, effect: EffectRequest) -> bool: ...

    async def source(
        self, config: IntakeConfig, source: LeadSource, actor_id: str | None
    ) -> VerifiedSource: ...
    async def recover(self, config: IntakeConfig, effect: EffectRequest) -> str | None: ...
    async def write(self, config: IntakeConfig, effect: EffectRequest) -> str: ...
    async def scan(
        self, config: IntakeConfig, start: datetime, end: datetime, cursor: str | None
    ) -> tuple[list[str], str | None]: ...


class IntakeAccess(BaseModel):
    source: LeadSource | None = None
    thread_id: str | None = None
    write: bool = True
    create_thread: bool = False
    #: The channel written to, when not the sales channel (a routed enquiry's).
    channel_id: str | None = None


type Reauthorize = Callable[[IntakeAccess], Awaitable[None]]
# `authorize_lead_read` for the calling reader; raises when the read is refused.
type AuthorizeRead = Callable[[LeadReadTarget], Awaitable[None]]


#: How many pending records, and as many archives, one automatic resume advances.
RESUME_BATCH: Final = 25


@dataclass(frozen=True)
class ResumeBatch:
    """What one automatic resume advanced, and whether more waits."""

    results: list[IntakeRecord]
    has_more_pending: bool
    has_more_archives: bool
    #: The last pending record listed: the next page starts after it.
    last_id: UUID | None = None
    #: Records this batch left failed for now: a provider that did not answer (a write a
    #: rule refused mid-delivery included), access that could not be checked, or mail still
    #: to archive. A record refused before delivery, or busy with another worker, is not a
    #: failure: it waits.
    failed: int = 0


class IntakeService:
    def __init__(
        self,
        store: IntakeStore,
        ports: IntakePorts,
        reauthorize: Reauthorize,
        *,
        authorize_read: AuthorizeRead,
        provenance: tuple[UUID, UUID] | None = None,
    ) -> None:
        self.store, self.ports, self.reauthorize = store, ports, reauthorize
        self.authorize_read = authorize_read
        self.provenance = provenance

    async def read_source(self, message_id: str) -> VerifiedSource:
        """Fetch an unexpired discovery for classification without retaining it."""
        config, _ = await self.store.configuration()
        source = LeadSource(
            kind=LeadSourceKind.GMAIL, mailbox=config.gmail_mailbox, message_id=message_id
        )
        await self.authorize_read(discovery_target(config, self.store.tenant_id))
        if not await self.store.is_discovered(config, message_id):
            raise ValueError("unexpired_discovery_required")
        verified = await self.ports.source(config, source, None)
        if verified.source != source:
            raise ValueError("source_identity_mismatch")
        if not await self.store.is_discovered(config, message_id):
            raise ValueError("unexpired_discovery_required")
        return verified.model_copy(update={"raw": None})

    async def submit(self, draft: LeadDraft, actor_id: str | None) -> IntakeRecord:
        """Store the decision on one mail, then deliver a lead (`decide`, then `resume`).

        A submit that stores nothing is recorded with its reason and raises `SubmitRefused`.
        """
        record = await self.decide(draft, actor_id)
        return await self.resume(record.id)

    async def decide(self, draft: LeadDraft, actor_id: str | None) -> IntakeRecord:
        result = await self._decide_mail(draft, actor_id, step=False, held_kind=None)
        if not isinstance(result, IntakeRecord):
            raise RuntimeError("named_hold_outside_step")
        return result

    async def decide_in_step(
        self,
        draft: LeadDraft,
        actor_id: str | None,
        held_kind: object | None,
        config: IntakeConfig,
    ) -> IntakeRecord | NamedHoldReceipt:
        """Decide a workflow step's mail under `config`, the configuration that admitted it."""
        return await self._decide_mail(
            draft, actor_id, step=True, held_kind=held_kind, config=config
        )

    async def _standing(self, record: IntakeRecord) -> IntakeRecord:
        """A stored decision this call did not make reaches only a caller who may read it, as
        it is stored now: its thread's readers are known only from its effects."""
        try:
            full = await self.store.get(record.id)
        except ValueError as exc:
            if str(exc) != "intake_not_found":
                raise
            raise SubmitRefused("mail_already_settled", recorded=False) from None
        try:
            await self.authorize_read(read_target(full))
        except Exception as exc:
            if passing_failure(exc):
                raise
            raise SubmitRefused("mail_already_settled", recorded=False) from None
        return full

    async def _decide_mail(
        self,
        draft: LeadDraft,
        actor_id: str | None,
        *,
        step: bool,
        held_kind: object | None,
        config: IntakeConfig | None = None,
    ) -> IntakeRecord | NamedHoldReceipt:
        if config is None:
            config, _ = await self.store.configuration()
        source: LeadSource | None = None
        try:
            try:
                source = draft_source(draft, config.gmail_mailbox)
            except ValidationError:
                raise SubmitRefused("source_invalid") from None
            if source is None:
                raise SubmitRefused("message_id_required")
            await self.reauthorize(IntakeAccess(source=source))
            if step:
                try:
                    await self.authorize_read(discovery_target(config, self.store.tenant_id))
                except Exception as exc:
                    if passing_failure(exc):
                        raise
                    raise SubmitRefused(failure_code(exc), access=True) from None
            existing = await self.store.existing(source)
            if existing is not None:
                return await self._standing(existing) if step else existing
            digest = self.store.digest_of(source)
            settled = await self.store.settled_without_record(digest)
            if settled == "named" and step:
                return NamedHoldReceipt()
            if settled is not None:
                raise SubmitRefused("mail_already_settled", recorded=False)
            if draft.outcome is None:
                raise SubmitRefused("classification_unknown")
            kind: HeldKind | None = None
            if step and held_kind is not None:
                if (
                    not isinstance(held_kind, str)
                    or held_kind not in HeldKind
                    or draft.outcome != DraftClassification.NEEDS_PERSON
                ):
                    raise SubmitRefused("held_kind_invalid")
                kind = HeldKind(held_kind)
            verified = await self.ports.source(config, source, actor_id)
            if verified.source != source:
                raise ValueError("source_identity_mismatch")
            provider_notice = source.kind == LeadSourceKind.GMAIL and is_provider_account_notice(
                verified.sender_address
            )
            policy = await self.store.policy()
            unnamed_kind = None
            if kind is not None and not provider_notice:
                if policy.held_user_ids.get(kind.value, ()):
                    try:
                        captured = await self.store.capture_named_hold(config, source, kind)
                    except ValueError as exc:
                        if str(exc) in {"mail_hold_undeliverable", "mail_already_settled"}:
                            raise SubmitRefused(str(exc)) from None
                        raise
                    if captured is None:
                        return NamedHoldReceipt()
                    return await self._standing(captured) if step else captured
                unnamed_kind = kind.value
            try:
                return await self._accept(
                    config,
                    verified,
                    draft,
                    actor_id,
                    policy,
                    provider_notice,
                    unnamed_kind=unnamed_kind,
                    replay=not step,
                )
            except DecidedElsewhere as other:
                return await self._standing(other.record)
            except SettledElsewhere as settled:
                if settled.how == "named" and step:
                    return NamedHoldReceipt()
                raise SubmitRefused("mail_already_settled", recorded=False) from None
        except StepNotEnded:
            raise  # The step's refusal, not the mail's: the caller says it.
        except Exception as exc:
            if isinstance(exc, PolicyChanged):
                refused = SubmitRefused("policy_changed", passing=True)
            elif isinstance(exc, SubmitRefused):
                refused = exc
            else:
                refused = SubmitRefused(
                    failure_code(exc),
                    passing=passing_failure(exc),
                    access=access_refusal(exc),
                )
            log.warning(
                "lead_intake.submit_refused",
                code=refused.code,
                err_type=type(exc).__name__,
                # Where it failed, never its message or values: either can hold mail text.
                fields=[".".join(map(str, e["loc"])) for e in exc.errors()][:10]
                if isinstance(exc, ValidationError)
                else None,
                frames=failure_frames(exc),
            )
            if refused.code not in _HELD_ONLY_CODES:
                try:
                    await self.store.record_failure(source, refused.code, self.provenance)
                except Exception as kept:
                    # A database still out fails this record too: the caller must still hear
                    # that it may try again, so the record waits for a try that lands.
                    if not (refused.passing and passing_failure(kept)):
                        raise
                    log.warning("lead_intake.failure_not_recorded", code=refused.code)
            raise refused from None

    async def resume_batch(
        self,
        reads: Callable[[], AbstractAsyncContextManager[AuthorizeRead]],
        *,
        skip: tuple[type[Exception], ...],
        limit: int = RESUME_BATCH,
        after_id: UUID | None = None,
        deadline: float | None = None,
    ) -> ResumeBatch:
        """Advance up to `limit` readable pending records of the current destination and
        revision, and as many non-leads whose mail is still to be archived. A record whose
        write is refused (`skip`) never stops the others; only the pending ones are returned.

        `reads` opens one read check for listing; it is closed before any write, and each
        write checks its own record again. A marker (`after_id`) that is gone starts over;
        past `deadline` (a `time.monotonic` value) no further record is started.
        """
        config, _ = await self.store.configuration()
        if after_id is not None:
            try:
                await self.store.get(after_id)
            except ValueError:  # erased or expired since: the next page starts over
                after_id = None
        async with reads() as authorize_read:
            pending = await self.store.list(
                limit=limit + 1,
                pending_only=True,
                destination_channel_id=config.channel_id,
                config_revision=config.revision,
                authorize_read=authorize_read,
                after_id=after_id,
            )
            # Any sales channel: marking mail read posts nothing; reads are still checked.
            unarchived = await self.store.list(
                limit=limit + 1, archive_due_only=True, authorize_read=authorize_read
            )
        results: list[IntakeRecord] = []
        listed = {r.id for r in pending[:limit]}
        failed, last_id = 0, after_id
        untried: list[IntakeRecord] = []
        # The two queues take turns, a lead first, so neither starves the other when the
        # deadline cuts a batch short.
        turns = [
            r
            for pair in zip_longest(pending[:limit], unarchived[:limit])
            for r in pair
            if r is not None
        ]
        for index, record in enumerate(turns):
            if deadline is not None and monotonic() > deadline:
                untried = turns[index:]  # they wait for the next step: no write is cut off
                break
            try:
                advanced = await self._resume(record.id)
            except IntakeBusy:
                advanced = None  # another worker has it now: neither done nor failed
            except ValueError as exc:
                if str(exc) != "intake_not_found":
                    raise
                advanced = None  # erased or expired since it was listed
            except FailedForNow as exc:
                log.info("lead_intake.resume_unchecked", code=failure_code(exc))
                failed += 1
                advanced = None
            except skip as exc:
                log.info("lead_intake.resume_refused", code=failure_code(exc))
                advanced = None
            if record.id in listed:
                last_id = record.id
            if advanced is None:
                continue
            # A failure this attempt left: the provider did not answer, or mail is still
            # to archive though this attempt tried (capture mode tries nothing).
            if config.mode != "capture" and (
                advanced.archive_due
                or (advanced.status == "pending" and advanced.error_code == "provider_unavailable")
            ):
                failed += 1
            if record.id in listed:
                results.append(advanced)
        return ResumeBatch(
            results,
            # Each queue says only what it left itself, so an archive cut short never holds
            # the lead cursor past leads that are all tried.
            has_more_pending=len(pending) > limit or any(r.id in listed for r in untried),
            has_more_archives=len(unarchived) > limit or any(r.id not in listed for r in untried),
            last_id=last_id,
            failed=failed,
        )

    async def _accept(
        self,
        config: IntakeConfig,
        verified: VerifiedSource,
        draft: LeadDraft,
        actor_id: str | None,
        policy: IntakePolicy,
        provider_notice: bool,
        *,
        unnamed_kind: str | None = None,
        replay: bool = True,
    ) -> IntakeRecord:
        source = verified.source
        gmail = source.kind == LeadSourceKind.GMAIL
        # Why a person must see this mail rather than the model's lead or non-lead.
        held: str | None = None
        if provider_notice:
            held = PROVIDER_NOTICE
        elif draft.outcome == DraftClassification.NEEDS_PERSON:
            held = (draft.reason or "").strip() or "The agent says a person must see it"
        elif (
            draft.is_lead
            and draft.outcome != DraftClassification.ROUTED  # another team's own address
            and gmail
            and not (
                {x.casefold() for x in verified.recipients}
                & {x.casefold() for x in config.recipients}
            )
        ):
            held = SENT_ELSEWHERE
        elif draft.is_lead and len(verified.text) > TEXT_LIMIT:
            # Its sender and quotes are never checked on part of it.
            held = TOO_LONG
        lead = draft.is_lead and held is None
        if (
            config.mode != "capture"
            and gmail
            and draft.outcome == DraftClassification.OTHER
            and held is None
            and not policy.keeps_in_inbox(verified.sender_address)
            and verified.has_unread_part_to_hold
        ):
            held = UNREAD_MAIL_PART
        route = policy.route(draft.route) if draft.outcome == DraftClassification.ROUTED else None
        if lead and draft.outcome == DraftClassification.ROUTED:
            if route is None:
                raise SubmitRefused("route_unknown")
            # A channel this run may not post in: the mail goes to a person, told why.
            try:
                await self.reauthorize(IntakeAccess(source=source, channel_id=route.channel_id))
            except Exception as exc:
                if not _refuses_writing(exc):
                    raise
                held, lead, route = ROUTE_CLOSED, False, None
        if lead and not (
            (draft.opportunity_description or "").strip() and (draft.thread_content or "").strip()
        ):
            raise SubmitRefused("lead_dossier_required")
        evidence = LeadEvidence(
            original_text=verified.text if lead else rejected_text(verified.text),
            raw_source=verified.raw,
            **draft.model_dump(
                include={
                    "enquirer_email",
                    "enquirer_name",
                    "company_name",
                    "company_domain",
                    "enquirer_evidence",
                    "company_evidence",
                    "attribution_value",
                    "attribution_evidence",
                }
            ),
        )
        if (
            not config.attribution_property
            or not evidence.attribution_evidence
            or evidence.attribution_evidence not in evidence.original_text
            or (evidence.attribution_value or "").casefold()
            not in evidence.attribution_evidence.casefold()
        ):
            evidence = evidence.model_copy(
                update={"attribution_value": None, "attribution_evidence": None}
            )
        evidence = verify_lead_evidence(evidence)
        if lead and gmail and route is None and not tied_to_mail(evidence):
            # Nothing is posted under a sender or a company the mail does not hold. A routed
            # enquiry's identity is removed below, and its thread is named only by the mail.
            held, lead = NOT_IN_MAIL, False
            evidence = evidence.model_copy(
                update={"original_text": rejected_text(evidence.original_text)}
            )
        settled = not lead and held is None and gmail
        keep = settled and policy.keeps_in_inbox(verified.sender_address)
        reason = (
            None
            if lead
            else one_line(
                held, draft.reason, draft.opportunity_description, "Not a lead", limit=200
            )
        )
        submission = LeadSubmission(
            source=verified.source,
            evidence=evidence,
            classification=(
                # A routed enquiry is stored as a project, posted to its route and never CRM.
                LeadClassification.PROJECT
                if lead and route is not None
                else LeadClassification(draft.outcome)
                if lead
                else LeadClassification.OTHER
            ),
            opportunity_description=(
                (draft.opportunity_description or "").strip() if lead else reason or ""
            ),
            # The service names the thread from the mail, whatever the draft says.
            thread_title=lead_thread_title(
                *(
                    (
                        # Only a name the mail holds names a mail's thread.
                        evidence.company_name
                        if named_in_mail(evidence.company_name, verified.text)
                        else None,
                        evidence.enquirer_name
                        if named_in_mail(evidence.enquirer_name, verified.text)
                        else None,
                        verified.sender_name or verified.sender_address,
                        verified.subject,
                    )
                    if gmail
                    else (evidence.company_name, evidence.enquirer_name, draft.thread_title)
                )
            ),
            thread_content=(
                # A routed enquiry's thread tags its route's people, fixed at capture.
                _with_mentions(draft.thread_content or "", route) if lead else reason or ""
            ),
            needs_person=held is not None,
            reason=reason,
            keep_in_inbox=keep,
            sender_address=verified.sender_address,
        )
        if lead and route is not None:
            # Another team's enquiry carries no CRM identity: even a release that knows no
            # routes, and is told to deliver it, stops before any CRM record.
            submission = submission.model_copy(
                update={
                    "evidence": submission.evidence.model_copy(
                        update={
                            "enquirer_email": None,
                            "enquirer_name": None,
                            "company_name": None,
                            "company_domain": None,
                            "enquirer_evidence": None,
                            "company_evidence": None,
                            "attribution_value": None,
                            "attribution_evidence": None,
                            "identity_verified": False,
                            "verification_notes": "Another team's enquiry: no CRM records",
                        }
                    )
                }
            )
        joining = joining_address(evidence.enquirer_email, self._own_domains(config))
        if lead and gmail and route is None and joining:
            # `tied_to_mail` held above: the address is in the mail. A later lead mail from the
            # sender of a lead still held joins that lead's thread instead of opening another.
            # One sender's mails are stored one at a time, so two never both open a thread.
            async with self.store.serialize(_enquirer_key(joining)):
                earlier = await self.store.earlier_lead(joining, config)
                if earlier is not None:
                    submission = submission.model_copy(update={"follow_up_of": earlier.id})
                return await self.store.accept(
                    config,
                    submission,
                    actor_id,
                    self.provenance,
                    unnamed_kind=unnamed_kind,
                    replay=replay,
                    thread_id=actual_thread_id(earlier) if earlier is not None else None,
                )
        # Capture changes no mail: a non-lead recorded then stays where it is for good.
        return await self.store.accept(
            config,
            submission,
            actor_id,
            self.provenance,
            unnamed_kind=unnamed_kind,
            replay=replay,
            archive_due=settled and not keep and config.mode != "capture",
            route=(
                CapturedRoute(name=route.name, notifier_user_ids=route.notifier_user_ids)
                if lead and route is not None
                else None
            ),
            channel_id=route.channel_id if lead and route is not None else None,
        )

    async def _effect(
        self,
        config: IntakeConfig,
        record: IntakeRecord,
        step: str,
        payload: dict[str, str],
        identity: str | None = None,
    ) -> str:
        if step == "starter":
            async with self.store.claim(f"discord-channel:{config.channel_id}"):
                return await self._apply_effect(config, record, step, payload, identity)
        return await self._apply_effect(config, record, step, payload, identity)

    async def _apply_effect(
        self,
        config: IntakeConfig,
        record: IntakeRecord,
        step: str,
        payload: dict[str, str],
        identity: str | None = None,
    ) -> str:
        # Checked again immediately before the write.
        access = IntakeAccess(
            source=record.submission.source if record.submission else None,
            thread_id=payload.get("thread") or record.progress.discord_thread_id,
            create_thread=step == "thread",
            channel_id=_routed_channel(record),
        )
        await self.reauthorize(access)
        live_record = await self.store.get(record.id)
        if live_record.submission is None or record.expires_at <= datetime.now(UTC):
            raise ValueError("intake_erased_or_expired")
        current, _ = await self.store.configuration()
        if current != config:
            raise ValueError("configuration_changed")
        if not delivered_here(record, config) and step != "archive":
            # Marking mail read posts nothing: the sales channel does not bind it.
            raise ValueError("destination_changed")
        key = hashlib.sha256(
            (
                f"{record.tenant_id}:{config.crm_connection_id}:{config.portal_id}:"
                f"{identity or record.id}:{step}"
            ).encode()
        ).hexdigest()
        saved = await self.store.effect(record.id, step)
        payload = {
            **payload,
            "_uncertain": str(saved is not None),
            "_accepted_at": record.created_at.isoformat(),
        }
        if saved is not None and step.startswith("follow_up:"):
            payload["_claimed"] = json.dumps(await self.store.claimed_thread_posts(record))
        if saved is not None and step == "starter":
            claimed, peer = await self.store.starter_recovery_facts(record)
            payload.update(_claimed=json.dumps(claimed), _uncertain_peer=str(peer))
        if step.startswith("dossier:") and record.submission:
            index = int(step.split(":")[1])
            payload["_prefix"] = json.dumps(split_dossier(dossier_content(record))[: index + 1])
        request = EffectRequest(step=step, key=key, payload=payload)
        if saved and saved.state == "completed":
            if payload.get("selected") and saved.remote_id != payload["selected"]:
                raise ReviewRequired("approved_selection_conflicts_with_recovery")
            return saved.remote_id or ""
        recovered = await self.ports.recover(config, request)
        if recovered is None and payload.get("adopt_only") == "True":
            # Another tool makes this record; no intent, so no write ever follows.
            raise DealWaiting("deal_waiting")
        if recovered is not None:
            if payload.get("selected") and recovered != payload["selected"]:
                raise ReviewRequired("approved_selection_conflicts_with_recovery")
            await self.store.intent(record.id, step, key)
            await self.store.finish(record.id, step, recovered)
            return recovered
        # An archive is a label change on the configured mailbox: it is safe to redo whatever
        # CRM connection keyed its first intent.
        if (
            saved
            and (saved.stable_key != key and step != "archive")
            or (saved and not self.ports.replay_safe(request))
        ):
            # Empty history is not proof a non-idempotent POST did not happen.
            raise ReviewRequired("uncertain_write")
        await self.store.intent(record.id, step, key)
        await self.reauthorize(access)
        remote_id = await self.ports.write(config, request)
        await self.store.finish(record.id, step, remote_id)
        return remote_id

    async def _authorize_effects(self, record: IntakeRecord) -> None:
        """Write authority over the record's actual destination and dossier thread."""
        await self.reauthorize(
            IntakeAccess(
                source=record.submission.source if record.submission else None,
                thread_id=actual_thread_id(record),
                channel_id=_routed_channel(record),
            )
        )

    async def get(self, intake_id: UUID) -> IntakeRecord:
        record = await self.store.get(intake_id)
        await self.authorize_read(read_target(record))
        return record

    # --- Research on the sender's company: set once, before the dossier's first post. ---

    def _own_domains(self, config: IntakeConfig) -> list[str]:
        return [config.gmail_mailbox, *config.recipients]

    async def _research_open(self, record: IntakeRecord) -> bool:
        """Research may still be set: nothing of the dossier was ever sent or intended."""
        if record.research_state not in (None, "tried"):
            return False
        for step in ("starter", "thread", "dossier:0"):
            if await self.store.effect(record.id, step) is not None:
                return False
        return True

    async def research_due(
        self, reads: Callable[[], AbstractAsyncContextManager[AuthorizeRead]], limit: int = 20
    ) -> list[UUID]:
        """Leads a research step may still look up, oldest first: undelivered, readable leads
        of the current destination and revision that no research step has taken, read page
        by page so older waiting leads never hide newer ones. A lead with nothing to look up
        is marked `skipped` here and not listed."""
        config, _ = await self.store.configuration()
        if config.mode == "capture":
            return []  # capture delivers nothing, so there is nothing to research for
        due: list[UUID] = []
        after: UUID | None = None
        for _ in range(RESEARCH_PAGES):
            async with reads() as authorize_read:
                page = await self.store.list(
                    limit=RESEARCH_PAGE,
                    pending_only=True,
                    destination_channel_id=config.channel_id,
                    config_revision=config.revision,
                    authorize_read=authorize_read,
                    after_id=after,
                )
            for record in page:
                if record.route is not None:
                    continue  # another team's enquiry gets no research, and no claim for it
                # A lead a step took but never finished (`tried`) gets another step.
                if record.research_state not in (None, "tried"):
                    continue
                if not await self._research_open(record):
                    continue
                if research_domain(record, self._own_domains(config)) is None:
                    # Delivery has it, or it was erased since: either way research is closed.
                    with contextlib.suppress(IntakeBusy, ValueError):
                        await self._research(record.id, skip=True)
                    continue
                due.append(record.id)
                if len(due) == limit:
                    return due
            if len(page) < RESEARCH_PAGE:
                break
            after = page[-1].id
        return due

    async def _research_lead(self, intake_id: UUID, config: IntakeConfig) -> IntakeRecord | None:
        """The lead, while research on it is open: captured for the current destination and
        revision, and nothing of its dossier ever sent or intended."""
        record = await self.store.get(intake_id)
        if not captured_here(record, config) or record.config_revision != config.revision:
            return None
        return record if await self._research_open(record) else None

    async def _research(self, intake_id: UUID, *, skip: bool = False) -> str | None:
        """Take a lead for research: its domain, with the lead marked `tried`; None, with
        it marked `skipped` or left as it is, when research is closed or has nothing to look
        up. A lead already `tried` gives its domain again, so a step whose answer was lost
        can carry on. Under the claim delivery holds, so it never races the first post."""
        config, _ = await self.store.configuration()
        async with self.store.claim(f"source:{intake_id}"):
            record = await self._research_lead(intake_id, config)
            if record is None:
                return None
            domain = None if skip else research_domain(record, self._own_domains(config))
            if record.research_state != "tried" or domain is None:
                record.research_state = "tried" if domain else "skipped"
                await self.store.save_research(record)
            return domain

    async def research_subject(self, intake_id: UUID) -> str | None:
        """The domain a research step looks up for this lead; None when it may not. The
        caller checks that the step may read the lead (`read_target`)."""
        return await self._research(intake_id)

    async def set_research(self, intake_id: UUID, lines: Sequence[str]) -> bool:
        """Store a lead's research block, once, if its dossier was never sent or intended;
        True when stored. Delivery then posts it inside the dossier (`dossier_content`)."""
        block = sanitize_research(lines)
        config, _ = await self.store.configuration()
        async with self.store.claim(f"source:{intake_id}"):
            record = await self._research_lead(intake_id, config)
            if block is None or record is None or record.research_state != "tried":
                return False
            record.research, record.research_state = block, "set"
            await self.store.save_research(record)
            return True

    async def advance(self, intake_id: UUID) -> IntakeRecord:
        """Run what effects remain; the result is not yet authorized for reading."""
        try:
            return await self._resume(intake_id)
        except IntakeBusy:
            return await self.store.get(intake_id)

    async def resume(self, intake_id: UUID) -> IntakeRecord:
        record = await self.advance(intake_id)
        await self.authorize_read(read_target(record))
        return record

    async def _resume(self, intake_id: UUID) -> IntakeRecord:
        # Admission only: the write is checked against the record's own channel below.
        await self.reauthorize(IntakeAccess(write=False))
        await self.store.purge(datetime.now(UTC))
        async with self.store.claim(f"source:{intake_id}"):
            record = await self.store.get(intake_id)
            config, _ = await self.store.configuration()
            if record.status in {"completed", "expired"} or config.mode == "capture":
                return record
            if record.status == "rejected":
                return await self._archive(config, record)
            policy = await self.store.policy()
            # A routed enquiry keeps the route and channel it was captured for.
            if not delivered_here(record, config) or (
                record.route is None and record.config_revision != config.revision
            ):
                # Target/connection changes cannot silently redirect accepted evidence.
                record.error_code = "config_revision_review"
                await self.store.save(record)
                return record
            try:
                await self._authorize_effects(record)
            except Exception as exc:
                if self._thread_unreachable(record, exc):
                    return await self._unreachable(record)
                # Only the routine's own run decides that a route's channel is closed to it,
                # and only on a refusal: anyone else's check, or a passing error, raises.
                if record.route is None or self.provenance is None or not _refuses_writing(exc):
                    raise
                record.status, record.error_code = "review", "route_channel_refused"
                record.progress.review_reason = record.error_code
                await self.store.save(record)
                return record
            submission = record.submission
            if submission is None:
                return record
            if (
                submission.source.kind == "gmail"
                and (submission.source.mailbox or "").casefold() != config.gmail_mailbox.casefold()
            ):
                record.error_code = "configured_mailbox_mismatch"
                await self.store.save(record)
                return record
            if submission.follow_up_of is not None:
                followed = await self._follow_up(config, record)
                if followed is not None:
                    return followed
                submission = record.submission  # it became a lead of its own
                assert submission is not None
            p = record.progress
            route = record.route
            # A routed enquiry posts in its captured channel and tags its route's people.
            where = (
                {
                    "channel": _routed_channel(record) or "",
                    "notify": json.dumps(route.notifier_user_ids),
                }
                if route is not None
                else {}
            )
            try:
                p.discord_message_id = await self._effect(
                    config, record, "starter", {"content": submission.thread_title, **where}
                )
                p.discord_thread_id = await self._effect(
                    config,
                    record,
                    "thread",
                    {"starter": p.discord_message_id, "title": submission.thread_title, **where},
                )
                chunks = split_dossier(dossier_content(record))
                if not chunks:
                    raise ReviewRequired("dossier_required")
                for index, chunk in enumerate(chunks):
                    await self._effect(
                        config,
                        record,
                        f"dossier:{index}",
                        {"thread": p.discord_thread_id, "content": chunk, **where},
                    )
                    p.discord_dossier_chunks_posted = index + 1
                if submission.source.kind == "gmail":
                    await self._effect(
                        config, record, "archive", {"message": submission.source.message_id}
                    )
                if route is not None:
                    # Another team's enquiry: posted and archived, and no CRM records.
                    record.status, record.error_code = "completed", None
                    await self.store.save(record)
                    return record
                if config.mode == "crm_paused":
                    record.status = "pending"
                    await self.store.save(record)
                    return record
                policy = await self.store.policy()
                e = submission.evidence
                if not e.identity_verified and not (
                    p.selected_company_id and p.selected_contact_id
                ):
                    raise ReviewRequired("identity_review")
                company_key = e.company_domain or f"selected:{p.selected_company_id}"
                async with self.store.claim(
                    f"company:{config.crm_connection_id}:{config.portal_id}:{company_key}"
                ):
                    p.company_id = await self._effect(
                        config,
                        record,
                        "company",
                        {
                            "name": e.company_name or "",
                            "domain": e.company_domain or "",
                            "selected": p.selected_company_id or "",
                        },
                        company_key,
                    )
                    # Aliases resolving to one company share the opportunity claim.
                    async with self.store.claim(
                        f"crm-company:{config.crm_connection_id}:{config.portal_id}:{p.company_id}"
                    ):
                        p.contact_id = await self._effect(
                            config,
                            record,
                            "contact",
                            {
                                "email": e.enquirer_email or "",
                                "selected": p.selected_contact_id or "",
                            },
                            e.enquirer_email,
                        )
                        deal_identity = await self.store.opportunity(
                            config, record, p.company_id, submission.opportunity_description
                        )
                        p.deal_id = await self._effect(
                            config,
                            record,
                            "deal",
                            {
                                "attribution_value": e.attribution_value or "",
                                "description": submission.opportunity_description,
                                "name": (
                                    f"{e.company_name or 'Lead'}: "
                                    f"{submission.opportunity_description}"
                                )[:200],
                                "company": p.company_id,
                                "contact": p.contact_id,
                                "domain": e.company_domain or "",
                                "company_name": e.company_name or "",
                                "selected": p.selected_deal_id or "",
                                "separate": str(p.separate_opportunity_confirmed),
                                "thread_url": f"https://discord.com/channels/{config.guild_id}/{p.discord_thread_id}",
                                "guild": config.guild_id,
                                "channel": config.channel_id,
                                "adopt_only": str(policy.deals_from_posts),
                            },
                            deal_identity,
                        )
                        await self.store.finish_opportunity(
                            deal_identity,
                            p.company_id,
                            submission.opportunity_description,
                            p.deal_id,
                        )
                        for entity in ("company", "contact", "deal"):
                            selected = getattr(p, f"selected_{entity}_id")
                            if selected and selected != getattr(p, f"{entity}_id"):
                                raise ReviewRequired("approved_selection_conflicts_with_recovery")
                        for kind, remote in (
                            ("companies", p.company_id),
                            ("contacts", p.contact_id),
                        ):
                            await self._effect(
                                config,
                                record,
                                f"association:{kind}",
                                {"deal": p.deal_id, "target": remote},
                            )
                record.status, record.error_code = "completed", None
                p.review_reason = None
            except DealWaiting:
                starter = await self.store.effect(record.id, "starter")
                if starter is not None and datetime.now(UTC) - starter.created_at > DEAL_WAIT:
                    record.status, record.error_code = "review", "deal_not_made"
                    p.review_reason = record.error_code
                else:
                    record.status, record.error_code = "pending", "deal_waiting"
            except ReviewRequired as exc:
                record.status, record.error_code = "review", str(exc)
                p.review_reason = record.error_code
            except Exception:
                # Provider bodies can contain customer data and credentials.
                record.status, record.error_code = "pending", "provider_unavailable"
            await self.store.save(record)
            return record

    async def _follow_up(self, config: IntakeConfig, record: IntakeRecord) -> IntakeRecord | None:
        """Post a later mail of a lead's sender in that lead's thread, then archive the mail.

        It waits while its earlier lead is still to be posted. When that lead is gone, or
        waits for a person before it has a thread, it joins another lead of the same sender,
        or becomes a lead of its own: then it returns None and is delivered as a lead.
        """
        submission = record.submission
        assert submission is not None and submission.follow_up_of is not None
        p = record.progress
        if p.discord_thread_id is None:
            email = submission.evidence.enquirer_email or ""
            async with self.store.serialize(_enquirer_key(email)):
                earlier = await self._live(submission.follow_up_of)
                if earlier is None or not joinable(earlier, config):
                    earlier = await self.store.earlier_lead(email, config, exclude=record.id)
                    record.submission = submission.model_copy(
                        update={"follow_up_of": earlier.id if earlier is not None else None}
                    )
                    # The readers it borrowed from its earlier lead go with it.
                    record.effects = [e for e in record.effects if e.step.startswith("follow_up:")]
                    if earlier is None:
                        # A lead of its own, delivered as one (research is for the next lead).
                        record.error_code, record.research_state = None, None
                        await self.store.save(record)
                        return None
                p.discord_thread_id = actual_thread_id(earlier)
                if p.discord_thread_id is None:
                    record.error_code = "earlier_lead_waiting"
                    await self.store.save(record)
                    return record
            try:
                await self._authorize_effects(record)
            except Exception as exc:
                if not self._thread_unreachable(record, exc):
                    raise
                return await self._unreachable(record)
        try:
            # One follow-up at a time in a thread, so two never interleave their posts.
            async with self.store.claim(f"discord-thread:{p.discord_thread_id}"):
                previous = ""
                for index, chunk in enumerate(split_dossier(follow_up_content(record))):
                    # A later part is recovered only as the post right after the one before.
                    previous = await self._effect(
                        config,
                        record,
                        f"follow_up:{index}",
                        {"thread": p.discord_thread_id, "content": chunk}
                        | ({"after": previous} if index else {}),
                    )
                    p.discord_dossier_chunks_posted = index + 1
            await self._effect(config, record, "archive", {"message": submission.source.message_id})
            # The earlier lead owns its CRM records and their review.
            record.status, record.error_code, p.review_reason = "completed", None, None
        except ReviewRequired as exc:
            if str(exc) == "earlier_thread_unreachable":
                return await self._unreachable(record)
            record.status, record.error_code = "review", str(exc)
            p.review_reason = record.error_code
        except IntakeBusy:
            raise
        except Exception:
            # Provider bodies can contain customer data and credentials.
            record.status, record.error_code = "pending", "provider_unavailable"
        await self.store.save(record)
        return record

    def _thread_unreachable(self, record: IntakeRecord, exc: BaseException) -> bool:
        """Whether the routine's own run finds a follow-up's thread gone or closed to it. Only
        its run decides that: anyone else's check, or a passing error, raises."""
        return (
            is_follow_up(record)
            and self.provenance is not None
            and isinstance(exc, PermissionError)
            and str(exc) == "dossier_thread_mismatch"
        )

    async def _unreachable(self, record: IntakeRecord) -> IntakeRecord:
        record.status, record.error_code = "review", "earlier_thread_unreachable"
        record.progress.review_reason = record.error_code
        # Its readers are its channel's again, so its owners can still read and resolve it.
        record.progress.discord_thread_id = None
        record.effects = [e for e in record.effects if e.step.startswith("follow_up:")]
        await self.store.save(record)
        return record

    async def _live(self, intake_id: UUID) -> IntakeRecord | None:
        """The record while it is held: None once erased, expired or gone."""
        try:
            record = await self.store.get(intake_id)
        except ValueError:
            return None
        return record if record.submission is not None else None

    async def _archive(self, config: IntakeConfig, record: IntakeRecord) -> IntakeRecord:
        """Mark a non-lead's mail read and archive it, once; a failure is retried later.

        A kept sender (the policy now), or a mailbox no longer configured, settles it untouched.
        A new revision or sales channel does not: marking mail read posts nothing.
        """
        submission = record.submission
        if not record.archive_due:
            return record
        settled = record.model_copy(update={"archive_due": False})
        if submission is None or (await self.store.policy()).keeps_in_inbox(
            submission.sender_address
        ):
            await self.store.archived(record.id)
            return settled
        if (submission.source.mailbox or "").casefold() != config.gmail_mailbox.casefold():
            # Another mailbox now: its mail is out of this service's reach, and stays put.
            log.info("lead_intake.archive_other_mailbox")
            await self.store.archived(record.id)
            return settled
        try:
            await self._authorize_effects(record)
            await self._effect(config, record, "archive", {"message": submission.source.message_id})
        except Exception as exc:  # a provider body can hold mail: keep its type only
            log.warning("lead_intake.archive_retry", err_type=type(exc).__name__)
            await self.store.archive_tried(record.id)
            return record
        await self.store.archived(record.id)
        return settled

    async def resolve(
        self, intake_id: UUID, resolution: IntakeResolution, actor_id: str
    ) -> IntakeRecord:
        # Admission only: the write is checked against the record's own channel below.
        await self.reauthorize(IntakeAccess(write=False))
        async with self.store.claim(f"source:{intake_id}"):
            record = await self.store.get(intake_id)
            # A resolver reads the record they decide on; may_resolve is live.
            await self.authorize_read(read_target(record))
            if record.status not in {"pending", "review"}:
                raise ValueError("intake_not_resolvable")
            current_config, _ = await self.store.configuration()
            if not delivered_here(record, current_config) or (
                record.route is None and record.config_revision != current_config.revision
            ):
                raise ValueError("config_revision_review")
            p = record.progress
            await self._authorize_effects(record)
            before = p.model_dump_json()
            starter_resolution: tuple[str, str | None] | None = None
            if resolution.deal_id and resolution.separate_opportunity_confirmed:
                raise ValueError("conflicting_resolution")
            if resolution.discord_message_id or resolution.discord_post_absence_confirmed:
                if resolution.discord_message_id and resolution.discord_post_absence_confirmed:
                    raise ValueError("conflicting_discord_resolution")
                intent = await self.store.effect(intake_id, "starter")
                if intent is None or intent.state == "completed" or record.submission is None:
                    raise ValueError("uncertain_starter_required")
                config, _ = await self.store.configuration()
                await self._authorize_effects(record)
                check = EffectRequest(
                    step="starter_resolution",
                    key=intent.stable_key,
                    payload={
                        "content": record.submission.thread_title,
                        "selected": resolution.discord_message_id or "",
                        "accepted_at": record.created_at.isoformat(),
                        "channel": _routed_channel(record) or "",
                    },
                )
                recovered = await self.ports.recover(config, check)
                if resolution.discord_message_id:
                    if recovered is None or recovered != resolution.discord_message_id:
                        raise ValueError("invalid_starter_selection")
                    starter_resolution = ("starter", recovered)
                    p.discord_message_id = recovered
                else:
                    if datetime.now(UTC) - intent.created_at < timedelta(minutes=10):
                        raise ValueError("absence_requires_ten_minutes")
                    if recovered != "absent":
                        raise ValueError("starter_candidates_require_selection")
                    starter_resolution = ("starter", None)
            for step in ("company", "contact", "deal"):
                selected = getattr(resolution, f"{step}_id")
                effect = await self.store.effect(intake_id, step)
                if (
                    effect
                    and effect.state != "completed"
                    and (selected or (step == "deal" and resolution.separate_opportunity_confirmed))
                ):
                    raise ValueError("recover_uncertain_create_first")
                completed = getattr(p, f"{step}_id")
                if completed and selected and completed != selected:
                    raise ValueError("completed_identity_immutable")
                if selected:
                    setattr(p, f"selected_{step}_id", selected)
            p.separate_opportunity_confirmed = resolution.separate_opportunity_confirmed
            p.resolved_by, p.resolution_evidence = actor_id, resolution.evidence
            p.review_reason, record.error_code = None, None
            await self.authorize_read(read_target(record))
            await self.store.audit(
                record, actor_id, before, p.model_dump_json(), effect_resolution=starter_resolution
            )
        return await self.resume(intake_id)

    async def scan(self) -> dict[str, object]:
        await self.reauthorize(IntakeAccess())
        config, _ = await self.store.configuration()
        await self.authorize_read(discovery_target(config, self.store.tenant_id))
        async with self.store.claim(f"mailbox:{self.store.mailbox_key(config)}"):
            state = await self.store.mailbox(config)
            anchor = state.checkpoint or config.reconciliation_start
            now = datetime.now(UTC)
            end = min(now, anchor + timedelta(days=7))
            start = max(config.reconciliation_start, anchor - timedelta(days=2))
            scan_id = await self.store.start_scan(config, start, end, _routine_run(self.provenance))
            discovered_count = 0
            cursor: str | None = None
            seen: set[str] = set()
            try:
                while True:
                    ids, cursor = await self.ports.scan(config, start, end, cursor)
                    new_ids = [
                        message
                        for message in ids
                        if not await self.store.seen_source(config, message)
                    ]
                    await self.store.record_discovered(config, new_ids, scan_id)
                    discovered_count += len(new_ids)
                    state.discovered = list(dict.fromkeys([*state.discovered, *new_ids]))
                    await self.store.save_mailbox(config, state)
                    if not cursor:
                        break
                    if cursor in seen:
                        raise ValueError("repeated_cursor")
                    seen.add(cursor)
                state.checkpoint, state.error_code = end, None
            except Exception:
                state.error_code = "mailbox_scan_failed"
            await self.store.finish_scan(scan_id, discovered_count, state.error_code)
            await self.store.save_mailbox(config, state)
            return dict(
                checkpoint=state.checkpoint,
                discovered=state.discovered[:100],
                has_more_discovered=len(state.discovered) > 100,
                caught_up=state.error_code is None and end == now,
                error_code=state.error_code,
            )
