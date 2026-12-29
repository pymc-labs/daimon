"""Durable lead intake contracts and conservative source-evidence rules."""

from __future__ import annotations

import difflib
import re
import unicodedata
from collections.abc import Iterable, Sequence
from datetime import UTC, datetime
from email.utils import getaddresses
from enum import StrEnum
from typing import Annotated, Final, Literal
from uuid import UUID

from daimon.core.access_policy import TenantAccessPolicy, is_invoker_allowed
from daimon.core.membership import Membership
from publicsuffixlist import PublicSuffixList
from pydantic import AwareDatetime, BaseModel, ConfigDict, Field, model_validator

#: The longest string a record field holds. Stored records are read back
#: against it, and the tools return whole records, so it bounds those too.
TEXT_LIMIT: Final[int] = 100_000
NonEmptyStr = Annotated[str, Field(min_length=1, max_length=TEXT_LIMIT)]


def rejected_text(text: str) -> str:
    """The text a record keeps of a source classified `other`.

    An email's headers, plain text and HTML together pass `TEXT_LIMIT` for an
    ordinary HTML newsletter. A source that cannot be recorded stays
    discovered and comes back on every scan. A rejected source has no
    delivery, no CRM write and no quote that anything relies on, and it was
    classified from its whole text, so its record keeps the start of it. A
    lead is never cut: its quotes and its sender are checked on the whole text.
    """
    return text[:TEXT_LIMIT]


class LeadSourceKind(StrEnum):
    GMAIL = "gmail"
    MANUAL = "manual"


class LeadClassification(StrEnum):
    CONSULTING = "consulting"
    PROJECT = "project"
    OTHER = "other"


class HeldKind(StrEnum):
    """The bounded model choices that can have named private recipients."""

    LEGAL = "legal"


# A mail a person must see is stored as `other`, status `rejected`, with
# `LeadSubmission.needs_person`: the release before this one treats it as final.
class DraftClassification(StrEnum):
    """What one mail is: a lead's kind, not a lead, or a mail a person must see."""

    CONSULTING = "consulting"
    PROJECT = "project"
    OTHER = "other"
    NEEDS_PERSON = "needs_person"
    #: An enquiry for another team, posted to the route the draft names (no CRM records).
    ROUTED = "routed"


class LeadStep(StrEnum):
    COMPANY = "company"
    CONTACT = "contact"
    DEAL = "deal"
    ASSOCIATIONS = "associations"
    DISCORD_MESSAGE = "discord_message"
    DISCORD_THREAD = "discord_thread"
    DISCORD_DOSSIER = "discord_dossier"
    ARCHIVE = "archive"


class LeadSource(BaseModel):
    """Immutable Gmail message or explicitly registered Discord message."""

    model_config = ConfigDict(frozen=True)
    kind: LeadSourceKind
    message_id: NonEmptyStr
    mailbox: str | None = None
    channel_id: str | None = None

    @model_validator(mode="after")
    def validate_identity(self) -> LeadSource:
        if self.kind == LeadSourceKind.GMAIL:
            if not self.mailbox or self.channel_id:
                raise ValueError("Gmail source requires actual mailbox and no channel_id")
        elif not self.channel_id or self.mailbox:
            raise ValueError("Manual source requires channel_id and no mailbox")
        return self

    @property
    def key(self) -> str:
        if self.kind == LeadSourceKind.GMAIL:
            return f"gmail:{(self.mailbox or '').strip().lower()}:{self.message_id}"
        return f"discord:{self.channel_id}:{self.message_id}"


class LeadEvidence(BaseModel):
    """Original source and quoted evidence for the proposed enquirer."""

    model_config = ConfigDict(frozen=True)
    original_text: NonEmptyStr
    raw_source: str | None = None
    enquirer_email: str | None = None
    enquirer_name: str | None = None
    company_name: str | None = None
    company_domain: str | None = None
    enquirer_evidence: str | None = None
    company_evidence: str | None = None
    attribution_value: str | None = None
    attribution_evidence: str | None = None
    identity_verified: bool = False
    verification_notes: str | None = None


class LeadSubmission(BaseModel):
    """Verified source, classification and prepared qualified-lead delivery."""

    model_config = ConfigDict(frozen=True)
    source: LeadSource
    evidence: LeadEvidence
    classification: LeadClassification
    opportunity_description: NonEmptyStr
    thread_title: NonEmptyStr
    thread_content: NonEmptyStr
    #: A person must see this mail: it gets no thread, no CRM record and no archive.
    needs_person: bool = False
    #: Why the mail is not a lead, or why a person must see it.
    reason: str | None = None
    #: A non-lead from a sender whose mail the policy keeps in the inbox, unread.
    keep_in_inbox: bool = False
    #: The outer From address, so the policy is checked again before archiving.
    sender_address: str = ""
    #: The sender's earlier lead, still held: this mail is posted in that lead's thread, with
    #: no thread, research or CRM record of its own (`is_follow_up`).
    follow_up_of: UUID | None = None


class LeadProgress(BaseModel):
    company_id: str | None = None
    contact_id: str | None = None
    deal_id: str | None = None
    discord_message_id: str | None = None
    discord_thread_id: str | None = None
    discord_dossier_chunks_posted: int = 0
    opportunity_id: UUID | None = None
    completed_steps: list[LeadStep] = Field(default_factory=lambda: list[LeadStep]())
    in_flight_step: LeadStep | None = None
    review_reason: str | None = None
    selected_company_id: str | None = None
    selected_contact_id: str | None = None
    selected_deal_id: str | None = None
    separate_opportunity_confirmed: bool = False
    resolved_by: str | None = None
    resolution_evidence: str | None = None


# A consumer address is not evidence of a distinct organization to create.
_PERSONAL_DOMAINS = frozenset(
    {
        "gmail.com",
        "googlemail.com",
        "outlook.com",
        "hotmail.com",
        "yahoo.com",
        "icloud.com",
        "proton.me",
        "protonmail.com",
        "aol.com",
        "live.com",
    }
)
_EMAIL_PATTERN = re.compile(r"[A-Z0-9.!#$%&'*+/=?^_`{|}~-]+@[A-Z0-9.-]+\.[A-Z]{2,}", re.IGNORECASE)
_FROM_PATTERN = re.compile(r"^\s*>?\s*From:\s*(.+)$", re.IGNORECASE | re.MULTILINE)


def verify_lead_evidence(evidence: LeadEvidence) -> LeadEvidence:
    """Require literal source quotes and the original sender for email identity."""
    reason: str | None = None
    email = (evidence.enquirer_email or "").strip().lower()
    domain = (evidence.company_domain or "").strip().lower().rstrip(".")
    quote = evidence.enquirer_evidence or ""
    company_quote = evidence.company_evidence or ""
    source = evidence.original_text
    if not email or not _EMAIL_PATTERN.fullmatch(email):
        reason = "An original-enquirer email address is required"
    elif (
        not quote
        or quote not in source
        or email not in {address.lower() for address in _EMAIL_PATTERN.findall(quote)}
    ):
        reason = "Enquirer email needs a verbatim quote from the verified source"
    else:
        # Forwarded blocks conventionally appear after the outer sender. When
        # multiple distinct original senders appear, do not choose one silently.
        sender_blocks = _FROM_PATTERN.findall(source)
        senders = [
            address.lower()
            for _, address in getaddresses(sender_blocks[1:] or sender_blocks)
            if address
        ]
        if senders and set(senders) != {email}:
            reason = "Forwarded sender identity is ambiguous or differs from enquirer"
    if reason is None:
        if not domain or domain in _PERSONAL_DOMAINS or "." not in domain:
            reason = "A verified organizational domain is required"
        elif not company_quote or company_quote not in source:
            reason = "Company identity needs a verbatim source quote"
        elif domain not in company_quote.lower():
            reason = "Company domain is absent from the company evidence"
        elif (
            not evidence.company_name or evidence.company_name.lower() not in company_quote.lower()
        ):
            reason = "Company name is absent from the company evidence"
        elif email.rsplit("@", 1)[-1] != domain:
            reason = "Enquirer and company domains differ; human identity review required"
    return evidence.model_copy(
        update={"identity_verified": reason is None, "verification_notes": reason}
    )


class LeadDealCandidate(BaseModel):
    id: NonEmptyStr
    name: str
    description: str = ""
    company_ids: list[str] = Field(default_factory=list)
    contact_ids: list[str] = Field(default_factory=list)
    is_closed: bool = False


class LeadOpportunityMatch(BaseModel):
    deal_id: str | None = None
    requires_review: bool = False
    reason: str | None = None


def normalize_project(value: str) -> str:
    return " ".join(re.findall(r"[\w]+", value.casefold()))


def get_relevant_deals(
    candidates: list[LeadDealCandidate],
    *,
    company_id: str,
    contact_id: str,
    company_name: str,
    company_domain: str,
    opportunity_description: str,
) -> list[LeadDealCandidate]:
    """Include associated open deals and plausible missing-association records."""
    relevant: list[LeadDealCandidate] = []
    company = normalize_project(company_name)
    domain = company_domain.casefold().strip()
    description = normalize_project(opportunity_description)
    for candidate in candidates:
        if candidate.is_closed:
            continue
        associated = company_id in candidate.company_ids or contact_id in candidate.contact_ids
        text = f"{candidate.name} {candidate.description}"
        normalized = normalize_project(text)
        plausible_orphan = not candidate.company_ids and (
            (bool(company) and f" {company} " in f" {normalized} ")
            or (bool(domain) and domain in text.casefold())
            or (bool(description) and description in normalized)
        )
        if associated or plausible_orphan:
            relevant.append(candidate)
    return relevant


def select_matching_opportunity(
    candidates: list[LeadDealCandidate],
    opportunity_description: str,
    progress: LeadProgress,
) -> LeadOpportunityMatch:
    """Reuse only a uniquely exact project match or an explicit human selection."""
    if progress.selected_deal_id:
        if any(candidate.id == progress.selected_deal_id for candidate in candidates):
            return LeadOpportunityMatch(deal_id=progress.selected_deal_id)
        return LeadOpportunityMatch(
            requires_review=True,
            reason="Selected opportunity is not a relevant open deal",
        )
    if progress.separate_opportunity_confirmed:
        return LeadOpportunityMatch()
    if not candidates:
        return LeadOpportunityMatch()
    description = normalize_project(opportunity_description)
    exact = [
        candidate
        for candidate in candidates
        if description
        and description
        in {
            normalize_project(candidate.description),
            normalize_project(candidate.name),
        }
    ]
    if len(candidates) == 1 and len(exact) == 1:
        return LeadOpportunityMatch(deal_id=exact[0].id)
    return LeadOpportunityMatch(
        requires_review=True,
        reason="Existing opportunities require selection or confirmation of a separate project",
    )


class IntakeConfig(BaseModel):
    """Operator-owned tenant configuration. Secrets are stored separately."""

    model_config = ConfigDict(frozen=True, extra="forbid")
    agent_id: UUID
    mode: str = Field(default="capture", pattern="^(capture|active|crm_paused)$")
    revision: int = Field(default=1, ge=1)
    guild_id: str
    channel_id: str
    source_connection_id: str
    gmail_mailbox: str = ""
    crm_connection_id: str
    portal_id: str
    routine_id: UUID | None = None
    #: The workflow that runs intake instead of a routine; at most one of the two is set.
    workflow_id: UUID | None = None
    recipients: tuple[str, ...] = ()
    notifier_user_ids: tuple[str, ...] = ()
    resolver_user_ids: tuple[str, ...] = ()
    pipeline: str = "default"
    stage: str = "appointmentscheduled"
    deal_fields: dict[str, str] = Field(default_factory=dict)
    attribution_property: str = ""
    retention_days: int = Field(default=90, ge=1, le=90)
    raw_retention_days: float = Field(default=7, gt=0, le=7)
    reconciliation_start: AwareDatetime

    @model_validator(mode="after")
    def raw_ttl_is_shorter(self) -> IntakeConfig:
        if self.raw_retention_days >= self.retention_days:
            raise ValueError("Raw source retention must be shorter than lead retention")
        if self.routine_id is not None and self.workflow_id is not None:
            raise ValueError("Intake is bound to a routine or a workflow, not both")
        return self


#: Why the service itself holds a mail for a person. A notice shows only these, never an
#: agent's own words, which may quote the mail.
PROVIDER_NOTICE = "A notice from the mail provider about this account"
SPARSE_DOCUMENT = "A document attached to a short mail needs a person"
SENT_ELSEWHERE = "A lead not sent to the intake addresses"
TOO_LONG = "A lead too long to record whole"
NOT_IN_MAIL = "The lead's sender or company is not in the mail"
ROUTE_CLOSED = "Daimon may not post in its team's channel"
SERVICE_HOLD_REASONS: Final = frozenset(
    {PROVIDER_NOTICE, SPARSE_DOCUMENT, SENT_ELSEWHERE, TOO_LONG, NOT_IN_MAIL, ROUTE_CLOSED}
)


def _sender_rule(rule: str) -> str:
    """A kept-sender rule as stored: an address, or `@domain` (a bare domain gains its `@`)."""
    rule = rule.strip().casefold()
    return rule if "@" in rule else f"@{rule}"


class IntakeRoute(BaseModel):
    """Another private channel enquiries of one kind are posted to, with no CRM records."""

    model_config = ConfigDict(frozen=True)
    #: The name a draft gives in `route`, such as `course`.
    name: str = Field(pattern=r"^[a-z0-9][a-z0-9-]{0,40}$")
    channel_id: str = Field(pattern=r"^\d+$")
    #: Who its threads tag, in place of the sales channel's notifiers.
    notifier_user_ids: tuple[Annotated[str, Field(pattern=r"^\d+$")], ...] = ()


class IntakePolicy(BaseModel):
    """Operator choices that never redirect accepted work: a routed enquiry keeps the route
    and channel it was captured for.

    Kept apart from `IntakeConfig`, so a change needs no new revision and the release before
    this one, whose config schema is strict, never sees a key it does not know.
    """

    model_config = ConfigDict(frozen=True, extra="ignore")
    #: Senders whose mail is never marked read or archived: an address, or a domain with
    #: its subdomains (`@github.com` covers `mail.github.com`).
    inbox_senders: tuple[str, ...] = ()
    #: Another tool (a Zapier zap) makes a deal for every post in the sales channel: lead
    #: intake waits for that deal and attaches its records to it, and never makes one.
    deals_from_posts: bool = False
    #: Discord user ids lead intake tells about mail a person must see, leads waiting for
    #: review, mail undecided for hours and failing runs. Empty: the bound routine's owner.
    owner_user_ids: tuple[str, ...] = ()
    #: A kind's private recipients. Unknown stored keys remain inert in this release.
    held_user_ids: dict[str, tuple[str, ...]] = Field(default_factory=dict)
    #: Enquiries posted to another private channel instead of the sales channel.
    routes: tuple[IntakeRoute, ...] = ()

    @model_validator(mode="after")
    def normalize(self) -> IntakePolicy:
        rules = tuple(dict.fromkeys(_sender_rule(r) for r in self.inbox_senders if r.strip()))
        if any(not r.rpartition("@")[2] or "." not in r.rpartition("@")[2] for r in rules):
            raise ValueError("A kept sender is an address or a domain such as github.com")
        object.__setattr__(self, "inbox_senders", rules)
        if any(not owner.isdigit() for owner in self.owner_user_ids):
            raise ValueError("An owner is a user id, a number")
        if any(not user.isdigit() for users in self.held_user_ids.values() for user in users):
            raise ValueError("A held mail recipient is a user id, a number")
        object.__setattr__(
            self,
            "held_user_ids",
            {
                kind: tuple(dict.fromkeys(users))
                for kind, users in self.held_user_ids.items()
                if users
            },
        )
        if len({r.name for r in self.routes}) != len(self.routes):
            raise ValueError("Each route has its own name")
        if len({r.channel_id for r in self.routes}) != len(self.routes):
            raise ValueError("Each route has its own channel")
        return self

    def route(self, name: str | None) -> IntakeRoute | None:
        return next((r for r in self.routes if r.name == (name or "").strip().casefold()), None)

    def named_for(self, kind: HeldKind | None) -> tuple[str, ...]:
        return self.held_user_ids.get(kind.value, ()) if kind is not None else ()

    def keeps_in_inbox(self, sender_address: str) -> bool:
        address = sender_address.strip().casefold()
        domain = address.rpartition("@")[2]
        for rule in self.inbox_senders:
            if rule.startswith("@"):
                if domain == rule[1:] or domain.endswith("." + rule[1:]):
                    return True
            elif address == rule:
                return True
        return False


def _words(value: str) -> str:
    """`value` as lowercase words between spaces, so a match is bounded by whole words."""
    return " " + " ".join(re.findall(r"\w+", value.casefold())) + " "


def named_in_mail(name: str | None, text: str) -> bool:
    """Whether `name` appears in `text` as whole words, ignoring case and punctuation."""
    words = _words(name or "")
    return words.strip() != "" and words in _words(text)


def tied_to_mail(evidence: LeadEvidence) -> bool:
    """Whether the draft's sender address is an address in the mail, and its company, when it
    names one, is named there or has its domain there (a draft may shorten the name).

    Checked before anything is posted, so a thread or a deal is never named after a sender
    or a company the mail does not hold. Matching is by whole address and whole words.
    """
    email = (evidence.enquirer_email or "").strip().casefold()
    addresses = {a.rstrip(".").casefold() for a in _ADDRESS_TOKEN.findall(evidence.original_text)}
    return (
        bool(email)
        and email in addresses
        and (
            not evidence.company_name
            or named_in_mail(evidence.company_name, evidence.original_text)
            or _domain_in_mail(evidence.company_domain, evidence.original_text)
        )
    )


#: A whole address as written, so a longer one is never read as a shorter one.
_ADDRESS_TOKEN = re.compile(r"[\w.!#$%&'*+/=?^`{|}~-]+@[\w.-]+")


def _domain_in_mail(domain: str | None, text: str) -> bool:
    """Whether `domain` stands whole in `text`: in an address, a link or on its own."""
    domain = (domain or "").strip().casefold().rstrip(".")
    if "." not in domain:
        return False
    pattern = r"(?<![\w.-])(?:[\w-]+\.)*" + re.escape(domain) + r"(?![\w-]|\.\w)"
    return re.search(pattern, text.casefold()) is not None


class LeadDraft(BaseModel):
    """The decision on one mail; the service fetches the mail and checks its quotes.

    A mail that is not a lead needs only its message id, the classification and a short
    reason. A lead adds its description, dossier and quoted evidence. The service names the
    thread from the mail. An unknown field is ignored and named in the result.
    """

    model_config = ConfigDict(extra="allow")
    source: LeadSource | None = Field(
        default=None, description="The mail's source; `message_id` alone is enough for Gmail."
    )
    message_id: str | None = Field(
        default=None, description="The Gmail message id, from lead_intake_resume."
    )
    # A string, so an unknown value is answered and recorded rather than refused unseen.
    classification: str = Field(
        description=(
            "consulting or project for a lead; other for a mail that is not a lead; "
            "needs_person for a mail a person must see, such as an account or security notice; "
            "routed for an enquiry the routine's instructions send to a named route."
        ),
        json_schema_extra={"enum": [value.value for value in DraftClassification]},
    )
    reason: str | None = Field(
        default=None, description="For other or needs_person: why, in a few words."
    )
    held_kind: (
        Annotated[str, Field(json_schema_extra={"enum": [kind.value for kind in HeldKind]})] | None
    ) = Field(
        default=None,
        description="For needs_person: legal for a contract or legal document sent for review."
        " An unknown kind uses the usual recipients.",
    )
    route: str | None = Field(
        default=None,
        description="For routed: the route's name, from the routine's instructions.",
    )
    opportunity_description: str | None = Field(
        default=None, description="For a lead: one line on what they want."
    )
    thread_title: str | None = Field(
        default=None,
        description=(
            "For a registration from a chat message: its thread's title. Gmail threads are "
            "named from the mail."
        ),
    )
    thread_content: str | None = Field(
        default=None, description="For a lead: the full dossier posted in its thread."
    )
    enquirer_email: str | None = None
    enquirer_name: str | None = None
    company_name: str | None = None
    company_domain: str | None = None
    enquirer_evidence: str | None = Field(
        default=None,
        description=(
            "For a lead: the original enquirer's From line, or another line of the mail with"
            " their email, copied exactly. In a forward, the original sender's, never the"
            " forwarder's."
        ),
    )
    company_evidence: str | None = Field(
        default=None,
        description=(
            "For a lead: a line of the mail, copied exactly, with the company name and domain"
            " together."
        ),
    )
    attribution_value: str | None = Field(
        default=None,
        description="Exact HubSpot option value of the configured attribution property.",
    )
    attribution_evidence: str | None = Field(
        default=None,
        description="Verbatim quote from the enquiry containing the attribution value.",
    )

    @property
    def outcome(self) -> DraftClassification | None:
        """The classification, or None when it is none of the five."""
        value = self.classification.strip().casefold()
        return DraftClassification(value) if value in DraftClassification else None

    @property
    def is_lead(self) -> bool:
        """A lead or a routed enquiry: both are posted with a dossier."""
        return self.outcome in (
            DraftClassification.CONSULTING,
            DraftClassification.PROJECT,
            DraftClassification.ROUTED,
        )

    @property
    def known_held_kind(self) -> HeldKind | None:
        value = (self.held_kind or "").strip().casefold()
        return HeldKind(value) if value in HeldKind else None


def draft_source(draft: LeadDraft, mailbox: str) -> LeadSource | None:
    """The mail a draft names: its `source`, else its Gmail `message_id` in `mailbox`."""
    message = (draft.message_id or "").strip()
    if draft.source is not None or not message:
        return draft.source
    return LeadSource(kind=LeadSourceKind.GMAIL, mailbox=mailbox, message_id=message)


#: Fields a model has sent in place of a draft field, and the field it meant.
_MEANT_FIELD: Final[dict[str, str]] = {
    "evidence": "`enquirer_evidence` and `company_evidence`",
    "quotes": "`enquirer_evidence` and `company_evidence`",
    "sender_evidence": "`enquirer_evidence`",
    "email": "`enquirer_email`",
    "sender": "`enquirer_email` and `enquirer_name`",
    "name": "`enquirer_name`",
    "company": "`company_name`",
    "domain": "`company_domain`",
    "title": "`thread_title` for a chat registration; Gmail threads are named from the mail",
    "content": "`thread_content`",
    "dossier": "`thread_content`",
    "body": "`thread_content`",
    "description": "`opportunity_description`",
    "summary": "`opportunity_description`",
    "rejection_reason": "`reason`",
    "classification_reason": "`reason`",
    "why": "`reason`",
    "id": "`message_id`",
    "gmail_message_id": "`message_id`",
}


_FIELD_NAME = re.compile(r"[A-Za-z_][A-Za-z0-9_]{0,40}")


def draft_notes(draft: LeadDraft) -> list[str]:
    """One sentence for each unknown field of `draft`, naming the field it was meant to be.

    A key is echoed only when it is a known mistake, in the word of `_MEANT_FIELD`; a key close
    to a draft field gets that field's name alone; any other is counted. No text a model copied
    into a key comes back.
    """
    notes: list[str] = []
    known = sorted(LeadDraft.model_fields)
    others = 0
    for key in sorted(draft.model_extra or {}):
        word = key.casefold() if _FIELD_NAME.fullmatch(key) else ""
        if word in _MEANT_FIELD:
            meant = _MEANT_FIELD[word]
            notes.append(f"`{word}` is not a field of the draft, so it was ignored; use {meant}.")
            continue
        close = difflib.get_close_matches(word, known, n=1, cutoff=0.75) if word else []
        if close:
            notes.append(f"A field that is not in the draft was ignored; use `{close[0]}`.")
        else:
            others += 1
    if others:
        notes.append(f"{others} more unknown field(s) were ignored.")
    return notes


#: Discord's longest thread name.
THREAD_TITLE_LIMIT: Final[int] = 100


def one_line(*candidates: str | None, limit: int = THREAD_TITLE_LIMIT) -> str:
    """The first non-empty candidate on one line, cut at a word to `limit` characters."""
    for candidate in candidates:
        line = " ".join((candidate or "").split())
        if not line:
            continue
        if len(line) <= limit:
            return line
        head = line[: limit - 1]
        space = head.rfind(" ")
        if space > limit // 2:
            head = head[:space]
        return head.rstrip(" ,;:-") + "\u2026"
    return ""


def lead_thread_title(*candidates: str | None) -> str:
    """A thread name from the first candidate that has one: it fits Discord's limit."""
    return one_line(*candidates) or "New lead"


class SubmitResult(BaseModel):
    """What a submit did, for the agent: no mail text comes back."""

    #: A named held mail has no lead-intake record or intake id.
    intake_id: UUID | None
    #: rejected (not a lead), held (a person must see it), pending, review, completed or
    #: expired (handled before; its record is gone).
    status: str
    #: One sentence: what happened and what becomes of the mail.
    outcome: str
    review_reason: str | None = None
    #: One sentence per field the draft got wrong.
    notes: list[str] = Field(default_factory=lambda: list[str]())


def is_follow_up(record: IntakeRecord) -> bool:
    """Whether the record is a later lead mail from the sender of an earlier lead."""
    return record.submission is not None and record.submission.follow_up_of is not None


def follow_up_content(record: IntakeRecord) -> str:
    """What a follow-up posts in the earlier lead's thread: one line that says what it is,
    then its dossier. Every post, retry and recovery renders it here, so all see one text."""
    content = record.submission.thread_content if record.submission else ""
    at = record.created_at.astimezone(UTC)
    # Its time makes its first post its own, so recovery never takes another mail's post.
    return f"{FOLLOW_UP_HEADING} ({at.day} {at:%b %Y, %H:%M:%S} UTC)\n{content}"


#: Local parts that name a shared inbox or a role, not one person: mail from one of them
#: never joins an earlier lead, since two people's enquiries may come through it.
_ROLE_LOCAL_PARTS: Final = frozenset(
    {
        "admin",
        "contact",
        "enquiries",
        "hello",
        "info",
        "inquiries",
        "marketing",
        "no-reply",
        "noreply",
        "office",
        "sales",
        "support",
        "team",
    }
)


def joining_address(email: str | None, own_addresses: Iterable[str]) -> str | None:
    """The address a later lead mail joins its sender's earlier lead by: one person's address,
    case-folded, outside our own domains and not a role or shared inbox; else None."""
    address = (email or "").strip().casefold()
    local, _, domain = address.rpartition("@")
    own = {a.strip().casefold().rpartition("@")[2] for a in own_addresses}
    if not local or not domain or domain in own or local in _ROLE_LOCAL_PARTS:
        return None
    return address


def step_posts_in_thread(step: str) -> bool:
    """Whether an effect step is a post in a lead's thread: a dossier part, or a follow-up's."""
    return step.startswith(("dossier:", "follow_up:"))


#: The words a follow-up's post starts with, in the earlier lead's thread.
FOLLOW_UP_HEADING: Final = "**Another mail from this sender**"


def is_held(record: IntakeRecord) -> bool:
    """Whether a person must see the record's mail: a non-lead kept out of every effect."""
    return (
        record.status == "rejected"
        and record.submission is not None
        and record.submission.needs_person
    )


class NamedHoldReceipt(BaseModel):
    """Content-free result of a named hold; there is no lead-intake record to read."""

    model_config = ConfigDict(frozen=True)


def submit_outcome(record: IntakeRecord | NamedHoldReceipt, *, capture: bool) -> str:
    """The sentence the agent gets for a stored record, by what will become of it."""
    if isinstance(record, NamedHoldReceipt):
        return (
            "Recorded: a person must see this mail. "
            "Leave it unread in the inbox and do not archive it."
        )
    gmail = record.submission is not None and record.submission.source.kind == "gmail"
    if record.status == "expired":
        return "This was handled before and its record has expired; nothing more happens."
    if is_held(record):
        return (
            "Recorded: a person must see this mail. Leave it unread in the inbox and do not "
            "archive it."
            if gmail
            else "Recorded: a person must see this message. Nothing is posted."
        )
    if record.status == "rejected":
        if not gmail:
            return "Recorded as not a lead. No thread and no CRM record are made."
        if record.submission is not None and record.submission.keep_in_inbox:
            return "Recorded as not a lead. The service leaves it unread in the inbox."
        if capture:
            return "Recorded as not a lead. Lead intake only records for now: it stays put."
        return "Recorded as not a lead. The service marks it read and archives it."
    if is_follow_up(record):
        if record.status == "completed":
            return (
                "Added to the thread of this sender's earlier lead; the mail is archived. "
                "No new CRM records."
            )
        if record.status == "pending" and capture:
            return (
                "Recorded as another mail from the sender of an earlier lead. Lead intake only "
                "records for now: nothing is posted."
            )
        if record.status == "pending":
            return (
                "Recorded as another mail from the sender of an earlier lead; the service "
                "adds it to that lead's thread. Do not post or archive it."
            )
    if record.status == "completed" and record.route is not None:
        return (
            "Recorded and posted to its team's channel; the mail is archived. No CRM records."
            if gmail
            else "Recorded and posted to its team's channel. No CRM records."
        )
    if record.status == "completed":
        return (
            "Recorded as a lead: its thread is posted, the mail is archived, and CRM is done."
            if gmail
            else "Recorded as a lead: its thread is posted, and CRM is done."
        )
    kind = "an enquiry for another team" if record.route else "a lead"
    if record.error_code in ("provider_unavailable", "deal_waiting"):
        return f"Recorded as {kind}; the rest is retried by itself. Do not post or archive it."
    if record.status == "review" or record.error_code:
        return f"Recorded as {kind}; it waits for a person's review. Do not post or archive it."
    if capture:
        return f"Recorded as {kind}. Lead intake only records for now: nothing is posted."
    return f"Recorded as {kind}; the service delivers it. Do not post or archive it yourself."


def decision_words(record: IntakeRecord | NamedHoldReceipt) -> str:
    """A decision as a person reads it on a workflow run's page."""
    if isinstance(record, NamedHoldReceipt):
        return "A person must see this mail."
    if record.status == "expired":
        return "Decided before; its record has expired."
    if is_held(record):
        return "A person must see this mail."
    if record.status == "rejected":
        return "Not a lead."
    if record.route:
        return "An enquiry for another team."
    if is_follow_up(record) and record.status != "review":
        return "Another mail from the sender of an earlier lead."
    if record.status == "review":
        return "A lead that waits for a person's review."
    return "A lead."


def submit_result(
    record: IntakeRecord | NamedHoldReceipt, draft: LeadDraft, *, capture: bool
) -> SubmitResult:
    if isinstance(record, NamedHoldReceipt):
        return SubmitResult(
            intake_id=None,
            status="held",
            outcome=submit_outcome(record, capture=capture),
            notes=draft_notes(draft),
        )
    return SubmitResult(
        intake_id=record.id,
        status="held" if is_held(record) else record.status,
        outcome=submit_outcome(record, capture=capture),
        review_reason=record.progress.review_reason,
        notes=draft_notes(draft),
    )


class LeadEffectState(BaseModel):
    step: str
    stable_key: str
    state: str
    remote_id: str | None
    created_at: datetime


class LeadDestination(BaseModel):
    """The sales channel a record was captured for; its readers stay that channel's."""

    model_config = ConfigDict(frozen=True)
    guild_id: str
    channel_id: str


class CapturedRoute(BaseModel):
    """The route a routed enquiry was captured for: fixed then, like its channel."""

    model_config = ConfigDict(frozen=True)
    name: str
    notifier_user_ids: tuple[str, ...] = ()


class IntakeRecord(BaseModel):
    id: UUID
    tenant_id: UUID
    source_digest: str
    status: str
    # Filled by the store from plaintext columns, never from the payload.
    destination: LeadDestination | None = None
    #: A non-lead whose mail the service still has to mark read and archive.
    archive_due: bool = False
    #: Another team's enquiry: the route it was captured for and who its thread tags. From a
    #: plaintext column, so no release's save of the payload can drop it.
    route: CapturedRoute | None = None
    submission: LeadSubmission | None
    progress: LeadProgress = Field(default_factory=LeadProgress)
    effects: list[LeadEffectState] = Field(default_factory=lambda: list[LeadEffectState]())
    actor_id: str | None = None
    agent_id: UUID | None = None
    routine_id: UUID | None = None
    #: The workflow and run that captured it, when a workflow's step did.
    workflow_id: UUID | None = None
    workflow_run_id: UUID | None = None
    execution_id: UUID | None = None
    config_revision: int
    error_code: str | None = None
    created_at: datetime
    expires_at: datetime
    raw_expires_at: datetime
    #: Web research on the sender's company, sanitized: set at most once, by a workflow's
    #: research step, before the dossier's first post, which then carries it
    #: (`dossier_content`). It lives in the sealed payload, so erasure takes it too.
    research: str | None = None
    #: None until a research step takes the lead; then `tried`, and `set` once stored, or
    #: `skipped` when there is nothing to look up (`research_domain`).
    research_state: Literal["tried", "set", "skipped"] | None = None


#: The research block's heading in a dossier: it follows the enquiry, so it cannot pass for it.
RESEARCH_HEADING: Final = "**Background on the sender's company** (from the web):"
#: A research block's limits: lines and characters.
RESEARCH_LINES: Final = 5
RESEARCH_CHARS: Final = 1000
_PUBLIC_SUFFIXES = PublicSuffixList(accept_unknown=False)
_LABEL = re.compile(r"^[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?$")
_DISPOSABLE_DOMAINS: Final = frozenset(
    {"mailinator.com", "guerrillamail.com", "10minutemail.com", "tempmail.com", "yopmail.com"}
)
#: A link in any form Discord turns into one: a scheme, `www.`, or a host with a path.
_URL = re.compile(r"\S*://\S*|www\.\S*|\b[\w-]+(?:\.[\w-]+)+/\S*", re.I)
#: Pings that need no angle brackets; every other Discord form needs them, and they go.
_PINGS = re.compile(r"@(?:everyone|here)\b", re.I)
_MARKDOWN = re.compile(r"([\\`*_~|#\[\]()-])")


def research_domain(record: IntakeRecord, own: Iterable[str]) -> str | None:
    """The one thing a research step may look up: the registrable domain of a verified
    enquirer's address. None for anything else, a personal or disposable address, or the
    tenant's own domains (`own`): a name or a sentence from the mail never leaves."""
    submission = record.submission
    if (
        submission is None
        or record.route is not None
        or submission.classification
        not in (LeadClassification.CONSULTING, LeadClassification.PROJECT)
    ):
        return None
    evidence = submission.evidence
    email = (evidence.enquirer_email or "").strip().lower()
    if not evidence.identity_verified or email.count("@") != 1:
        return None
    try:
        host = email.split("@")[1].encode("idna").decode("ascii")
    except UnicodeError:
        return None
    labels = host.split(".")
    if len(host) > 253 or len(labels) < 2 or not all(_LABEL.match(x) for x in labels):
        return None
    domain = _PUBLIC_SUFFIXES.privatesuffix(host)
    excluded = (
        _PERSONAL_DOMAINS
        | _DISPOSABLE_DOMAINS
        | {
            found
            for d in own
            if (found := _PUBLIC_SUFFIXES.privatesuffix(d.lower().rsplit("@", 1)[-1]))
        }
    )
    return domain if domain and domain not in excluded else None


def _plain(line: str) -> str:
    """One research line as plain words: normalized first, then every link, ping and Discord
    form removed until nothing more goes, so no removal can rebuild one."""
    text = unicodedata.normalize("NFKC", line)
    text = "".join(c for c in text if unicodedata.category(c)[0] != "C" or c == " ")
    text = text.replace("<", " ").replace(">", " ")
    while True:
        cleaner = _PINGS.sub("", _URL.sub("", text))
        if cleaner == text:
            break
        text = cleaner
    return " ".join(text.split())


def sanitize_research(lines: Sequence[str]) -> str | None:
    """A research block a web page can shape only in its words: at most `RESEARCH_LINES`
    lines and `RESEARCH_CHARS` characters, no links, mentions, channel or emoji forms, and
    Markdown escaped. None when nothing is left. The final text is checked again."""
    kept: list[str] = []
    for line in lines:
        text = _plain(line)
        if not text or "://" in text or _PINGS.search(text):
            continue  # anything still link- or ping-shaped is dropped, not mended
        kept.append(f"- {_MARKDOWN.sub(r'\\\1', text)}")
        if len(kept) == RESEARCH_LINES:
            break
    while kept and len("\n".join(kept)) > RESEARCH_CHARS:
        kept.pop()  # whole lines only: a cut could leave a stray escape
    return "\n".join(kept) or None


def dossier_content(record: IntakeRecord) -> str:
    """What a lead's dossier posts: its thread content, then its research block when set.
    Every post, retry and recovery of the dossier renders it here, so all see one text."""
    content = record.submission.thread_content if record.submission else ""
    if record.research_state == "set" and record.research:
        # A code block the dossier left open is closed, so the block never reads as code.
        fences = sum(
            1
            for line in content.split("\n")
            # A line that opens and closes its own block toggles nothing.
            if line.lstrip().startswith(_FENCE) and line.count(_FENCE) == 1
        )
        closed = f"{content}\n{_FENCE}" if fences % 2 else content
        return f"{closed}\n\n{RESEARCH_HEADING}\n{record.research}"
    return content


def captured_here(record: IntakeRecord, config: IntakeConfig) -> bool:
    """Effects land only where the record's readers were fixed at capture."""
    return record.destination is not None and (
        record.destination.guild_id,
        record.destination.channel_id,
    ) == (config.guild_id, config.channel_id)


def delivered_here(record: IntakeRecord, config: IntakeConfig) -> bool:
    """`captured_here`, or a routed enquiry in this server: it goes to its captured channel."""
    if record.route is None:
        return captured_here(record, config)
    return record.destination is not None and record.destination.guild_id == config.guild_id


class IntakeResolution(BaseModel):
    model_config = ConfigDict(extra="forbid")
    company_id: str | None = Field(default=None, pattern=r"^\d+$", max_length=20)
    contact_id: str | None = Field(default=None, pattern=r"^\d+$", max_length=20)
    deal_id: str | None = Field(default=None, pattern=r"^\d+$", max_length=20)
    separate_opportunity_confirmed: bool = False
    discord_message_id: str | None = Field(default=None, pattern=r"^\d+$", max_length=20)
    discord_post_absence_confirmed: bool = False
    evidence: str = Field(min_length=20, max_length=2000)


def may_resolve(
    *,
    user_id: str,
    role_ids: tuple[str, ...],
    core_role_ids: tuple[str, ...],
    resolver_ids: tuple[str, ...],
    routine: bool,
    member: bool,
) -> bool:
    """Resolution is a human business grant, independent of server admin status."""
    return (
        member
        and not routine
        and (user_id in resolver_ids or bool(set(role_ids) & set(core_role_ids)))
    )


class IntakeBusy(Exception):
    """Another worker holds the source or company claim; resume later."""


def authorize_intake_actor(
    config: IntakeConfig,
    policy: TenantAccessPolicy,
    *,
    user_id: str,
    facts: Membership,
    agent_id: UUID | None,
    routine_id: UUID | None,
    execution_active: bool,
    resolve: bool = False,
    workflow_id: UUID | None = None,
) -> None:
    """Require live admission plus the named routine (or workflow) or human business grant."""
    if agent_id != config.agent_id or facts.is_member is not True:
        raise PermissionError("intake_actor_not_admitted")
    if not is_invoker_allowed(
        policy,
        external_user_id=user_id,
        is_admin=facts.is_admin,
        role_ids=facts.role_ids,
        verified_membership=facts.is_member,
    ):
        raise PermissionError("invoker_not_allowed")
    if routine_id is not None and (
        routine_id != config.routine_id or not execution_active or resolve
    ):
        raise PermissionError("routine_not_authorized")
    if workflow_id is not None and (
        workflow_id != config.workflow_id or not execution_active or resolve
    ):
        raise PermissionError("routine_not_authorized")
    if resolve and not may_resolve(
        user_id=user_id,
        role_ids=facts.role_ids,
        core_role_ids=policy.invoker_role_ids,
        resolver_ids=config.resolver_user_ids,
        routine=routine_id is not None or workflow_id is not None,
        member=facts.is_member is True,
    ):
        raise PermissionError("sales_resolver_or_core_role_required")


DISCORD_MESSAGE_LIMIT = 2000
_FENCE = "```"
# Room for a reopened fence line before a chunk and a closing fence after it.
_MAX_REOPENED_FENCE = 40
_FENCE_RESERVE = 2 * _MAX_REOPENED_FENCE + len("\n") + len("\n" + _FENCE)


def split_dossier(content: str, limit: int = DISCORD_MESSAGE_LIMIT) -> list[str]:
    """Split on paragraph, then line boundaries; a cut code block is closed and reopened."""
    lines = [
        piece
        for line in content.strip().split("\n")
        for piece in _split_long_line(line, limit - _FENCE_RESERVE)
    ]
    # open_fences[i] is the fence line still open before lines[i].
    open_fences: list[str | None] = [None]
    for line in lines:
        is_fence = line.lstrip().startswith(_FENCE)
        opened = open_fences[-1]
        if is_fence:
            opened = None if opened else line.strip()[:_MAX_REOPENED_FENCE]
        open_fences.append(opened)

    def render(start: int, end: int) -> str:
        reopened = open_fences[start]
        still_open = open_fences[end]
        body = "\n".join(lines[start:end])
        return (
            (f"{reopened}\n" if reopened else "") + body + (f"\n{_FENCE}" if still_open else "")
        ).strip()

    chunks: list[str] = []
    start = 0
    while start < len(lines):
        end = start + 1
        paragraph_end: int | None = None
        while end < len(lines) and len(render(start, end + 1).encode("utf-16-le")) // 2 <= limit:
            end += 1
            if not lines[end - 1].strip():
                paragraph_end = end
        if (
            end < len(lines)
            and paragraph_end is not None
            and len(render(start, paragraph_end)) >= limit // 2
        ):
            end = paragraph_end
        chunk = render(start, end)
        if chunk and chunk != _FENCE and not _is_empty_fence(chunk):
            chunks.append(chunk)
        start = end
    return chunks


def _split_long_line(line: str, width: int) -> list[str]:
    if len(line.encode("utf-16-le")) // 2 <= width:
        return [line]
    pieces: list[str] = []
    current: list[str] = []
    units = 0
    for char in line:
        size = 2 if ord(char) > 0xFFFF else 1
        if units + size > width:
            pieces.append("".join(current))
            current, units = [], 0
        current.append(char)
        units += size
    if current:
        pieces.append("".join(current))
    return pieces


def _is_empty_fence(chunk: str) -> bool:
    lines = chunk.split("\n")
    return len(lines) == 2 and all(line.strip().startswith(_FENCE) for line in lines)
