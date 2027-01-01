"""Durable coordinator parity against isolated Postgres and synthetic providers."""

from __future__ import annotations

import asyncio
import contextlib
import json
from collections.abc import AsyncIterator, Sized
from datetime import UTC, datetime, timedelta
from email.message import EmailMessage
from pathlib import Path
from types import SimpleNamespace
from uuid import UUID, uuid4

import httpx
import pytest
from cryptography.fernet import Fernet
from daimon.core.access_policy import TenantAccessPolicy
from daimon.core.errors import FailedForNow
from daimon.core.execution_grant import WorkflowExecution
from daimon.core.github_credentials import build_multifernet
from daimon.core.lead_intake import (
    DISCORD_MESSAGE_LIMIT,
    RESEARCH_HEADING,
    ROUTE_CLOSED,
    TEXT_LIMIT,
    DraftClassification,
    IntakeBusy,
    IntakeConfig,
    IntakePolicy,
    IntakeRecord,
    IntakeResolution,
    IntakeRoute,
    LeadDraft,
    LeadSource,
    LeadSourceKind,
    dossier_content,
    is_held,
    split_dossier,
    submit_outcome,
    submit_result,
)
from daimon.core.lead_intake_access import (
    LeadReadDenied,
    LeadReader,
    LeadReadTarget,
    NativeChannel,
    authorize_lead_read,
    read_target,
)
from daimon.core.lead_intake_notices import (
    LeadNotice,
    Outcome,
    due_lead_notices,
    poll_lead_notices_once,
)
from daimon.core.lead_intake_service import (
    AuthorizeRead,
    DealWaiting,
    EffectRequest,
    IntakeAccess,
    IntakeService,
    SubmitRefused,
    VerifiedSource,
)
from daimon.core.lead_source import EmailAttachment, _part_counts_for_hold, _part_hold_facts
from daimon.core.membership import Membership
from daimon.core.stores.direct_messages import set_dm_enabled
from daimon.core.stores.execution_grants import routine_execution
from daimon.core.stores.lead_intake import IntakeStore, erase_actor
from daimon.core.stores.lead_intake_notices import claim_delivery, settle_delivery
from daimon.testing.factories import make_routine, make_tenant
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker
from structlog.testing import capture_logs

FIXTURES = json.loads(
    (Path(__file__).parent / "fixtures/lead_intake/classification.json").read_text()
)


@pytest.fixture
async def lead_sessions(
    db_nullpool_engine: AsyncEngine, db_clean: None
) -> async_sessionmaker[AsyncSession]:
    return async_sessionmaker(db_nullpool_engine, expire_on_commit=False)


class FakePorts:
    def __init__(self, source_text: str) -> None:
        self.source_text = source_text
        self.remote: dict[str, str] = {}
        self.writes: list[str] = []
        #: What each write carried, by step: a dossier chunk's text.
        self.contents: dict[str, str] = {}
        #: The thread each post went to, by step.
        self.threads: dict[str, str | None] = {}
        #: The dossier prefix each recovery was given, by step, in order.
        self.prefixes: dict[str, list[str]] = {}
        self.fail_step: str | None = None
        self.fail_before = False
        self.recipients: tuple[str, ...] = ("intake@example.test",)
        self.scan_fail = False
        self.sender: tuple[str, str] = ("Ada", "ada@synthetic.example")
        self.subject = "Forecasting"
        self.source_error: Exception | None = None
        #: A mail's own text, by message id, where it differs from `source_text`.
        self.texts: dict[str, str] = {}

    async def source(
        self, config: IntakeConfig, source: LeadSource, actor_id: str | None
    ) -> VerifiedSource:
        if self.source_error is not None:
            raise self.source_error
        return VerifiedSource(
            source=source,
            text=self.texts.get(source.message_id, self.source_text),
            raw="sanitized raw text",
            recipients=self.recipients,
            sender_name=self.sender[0],
            sender_address=self.sender[1],
            subject=self.subject,
        )

    async def recover(self, config: IntakeConfig, effect: EffectRequest) -> str | None:
        if "_prefix" in effect.payload:
            self.prefixes.setdefault(effect.step, []).append(effect.payload["_prefix"])
        return effect.payload.get("selected") or self.remote.get(effect.key)

    def replay_safe(self, effect: EffectRequest) -> bool:
        return False

    async def write(self, config: IntakeConfig, effect: EffectRequest) -> str:
        if effect.step == "deal" and effect.payload.get("adopt_only") == "True":
            raise DealWaiting("deal_waiting")
        if self.fail_before and self.fail_step == effect.step:
            raise TimeoutError("synthetic response loss")
        identity = str(len(self.remote) + 100)
        self.remote[effect.key] = identity
        self.writes.append(effect.step)
        self.contents[effect.step] = str(effect.payload.get("content", ""))
        self.threads[effect.step] = effect.payload.get("thread")
        if self.fail_step == effect.step:
            raise TimeoutError("synthetic response loss")
        return identity

    async def scan(
        self, config: IntakeConfig, start: datetime, end: datetime, cursor: str | None
    ) -> tuple[list[str], str | None]:
        if cursor and self.scan_fail:
            raise TimeoutError("synthetic page failure")
        return (["archived-a"], "next") if not cursor else (["archived-b"], None)


async def noop(access: IntakeAccess) -> None:
    pass


async def readable(target: LeadReadTarget) -> None:
    pass


def draft(classification: str = "project", message: str = "immutable-1") -> LeadDraft:
    return LeadDraft(
        source=LeadSource(
            kind=LeadSourceKind.GMAIL, mailbox="owner@example.test", message_id=message
        ),
        classification=DraftClassification(classification),
        opportunity_description="Forecast project",
        thread_title="Synthetic",
        thread_content="Research summary\nDRAFT reply: Thank you for your enquiry.",
        enquirer_email="ada@synthetic.example",
        company_name="Synthetic",
        company_domain="synthetic.example",
        enquirer_evidence="From: Ada <ada@synthetic.example>",
        company_evidence="Ada, Synthetic synthetic.example",
    )


async def setup(
    sessions: async_sessionmaker[AsyncSession], mode: str = "capture"
) -> tuple[IntakeStore, IntakeService, FakePorts]:
    async with sessions() as session, session.begin():
        tenant = await make_tenant(session)
    store = IntakeStore(sessions, build_multifernet((Fernet.generate_key().decode(),)), tenant.id)
    config = IntakeConfig(
        agent_id=uuid4(),
        guild_id="1",
        channel_id="2",
        source_connection_id="gmail-1",
        gmail_mailbox="owner@example.test",
        crm_connection_id="hubspot-1",
        portal_id="3",
        recipients=("intake@example.test",),
        mode=mode,
        reconciliation_start=datetime.now(UTC) - timedelta(days=1),
    )
    await store.configure(config, {"hubspot_access_token": "synthetic"})
    ports = FakePorts(FIXTURES[-2]["text"])
    return store, IntakeService(store, ports, noop, authorize_read=readable), ports


@pytest.mark.parametrize("row", FIXTURES, ids=[r["kind"] for r in FIXTURES])
async def test_fake_model_classification_replay(
    lead_sessions: async_sessionmaker[AsyncSession], row: dict[str, str]
) -> None:
    store, service, ports = await setup(lead_sessions, "active")
    ports.source_text = row["text"]
    discovered = await service.scan()
    assert isinstance(discovered["discovered"], list)
    assert "archived-a" in discovered["discovered"]
    fetched = await service.read_source("archived-a")
    assert fetched.text == row["text"] and fetched.raw is None
    # Replay the model decision from the text actually fetched through the
    # configured mailbox, without a separately provisioned model credential.
    classification = next(
        item["classification"] for item in FIXTURES if item["text"] == fetched.text
    )
    result = await service.submit(draft(classification, "archived-a"), "7")
    if row["classification"] == "other":
        assert result.status == "rejected"
        assert ports.writes == ["archive"], "Junk is only marked read and archived"
    else:
        assert result.status == "completed"
        assert ports.writes == [
            "starter",
            "thread",
            "dossier:0",
            "archive",
            "company",
            "contact",
            "deal",
            "association:companies",
            "association:contacts",
        ]
    assert (await store.get(result.id)).submission == result.submission


_NEWSLETTER_HTML = "<p>newsletter</p>" * 15_000  # 255,000 characters, as a real one has


async def test_a_long_source_that_is_not_a_lead_is_recorded_and_not_scanned_again(
    lead_sessions: async_sessionmaker[AsyncSession],
) -> None:
    """A source that cannot be recorded stays discovered and comes back on every scan."""
    store, service, ports = await setup(lead_sessions, "active")
    ports.source_text = FIXTURES[2]["text"] + "\n" + _NEWSLETTER_HTML
    await service.scan()
    fetched = await service.read_source("archived-a")
    assert fetched.text == ports.source_text, "it is classified from its whole text"

    result = await service.submit(draft("other", "archived-a"), "7")

    assert result.status == "rejected" and ports.writes == ["archive"]
    kept = (await store.get(result.id)).submission
    assert kept is not None
    assert kept.evidence.original_text == ports.source_text[:TEXT_LIMIT]
    config, _ = await store.configuration()
    assert "archived-a" not in (await store.mailbox(config)).discovered


async def test_a_long_lead_goes_to_a_person_and_is_never_checked_on_part(
    lead_sessions: async_sessionmaker[AsyncSession],
) -> None:
    """Its sender and quotes are checked on the whole text or not at all: a person reads it."""
    store, service, ports = await setup(lead_sessions, "active")
    ports.source_text += "\n" + _NEWSLETTER_HTML
    await service.scan()

    result = await service.submit(draft("project", "archived-a"), "7")

    assert is_held(result) and ports.writes == []
    kept = result.submission
    assert kept is not None and kept.needs_person and kept.classification == "other"
    assert kept.evidence.original_text == ports.source_text[:TEXT_LIMIT]
    config, _ = await store.configuration()
    assert "archived-a" not in (await store.mailbox(config)).discovered


@pytest.mark.parametrize(
    "shape",
    [
        {"thread_title": "Rejected: " + "a cold pitch about link building " * 5},
        {
            "evidence": {"quote": "From: Ada"},
            "rejection_reason": "A newsletter",
            "Ada Lovelace <ada@synthetic.example>": "copied mail text",
            "Ada_Lovelace": "copied mail text",
            "company_Ada": "copied mail text",
        },
        {"reason": "A recruiter"},
    ],
    ids=["140-character title", "unknown fields", "id and reason only"],
)
async def test_a_submit_that_is_not_a_lead_cannot_fail_on_its_shape(
    lead_sessions: async_sessionmaker[AsyncSession], shape: dict[str, object]
) -> None:
    store, service, ports = await setup(lead_sessions, "active")
    await service.scan()
    submitted = LeadDraft.model_validate(
        {"message_id": "archived-a", "classification": "other", **shape}
    )

    result = await service.submit(submitted, "7")

    assert result.status == "rejected" and ports.writes == ["archive"]
    assert result.submission is not None and result.submission.reason
    assert len(result.submission.thread_title) <= 100
    notes = submit_result(result, submitted, capture=False).notes
    named = [n.split("`")[1] for n in notes if n.startswith("`")]
    assert named == sorted(k for k in submitted.model_extra or {} if "Ada" not in k)
    assert not any("Ada" in note for note in notes), "a key's text never comes back"
    if "evidence" in shape:
        assert "`enquirer_evidence` and `company_evidence`" in notes[1]
        assert any(
            n.startswith("A field that is not in the draft was ignored; use `company_")
            for n in notes
        )
        assert notes[-1] == "2 more unknown field(s) were ignored."
    config, _ = await store.configuration()
    assert "archived-a" not in (await store.mailbox(config)).discovered


async def test_the_service_names_a_lead_thread_from_the_mail(
    lead_sessions: async_sessionmaker[AsyncSession],
) -> None:
    _, service, ports = await setup(lead_sessions)
    ports.sender = ("", "ada@synthetic.example")
    ports.subject = "Forecasting " * 12
    unnamed = draft().model_copy(
        update={"company_name": None, "enquirer_name": None, "thread_title": "A run summary"}
    )

    result = await service.submit(unnamed, "7")

    assert result.submission is not None
    assert result.submission.thread_title == "ada@synthetic.example"
    named = await service.submit(draft(message="immutable-2"), "7")
    assert named.submission is not None and named.submission.thread_title == "Synthetic"
    ports.sender = ("Ada Quill", "ada@synthetic.example")
    invented = await service.submit(
        unnamed.model_copy(
            update={"enquirer_name": "Grace Hopper", "source": None, "message_id": "immutable-4"}
        ),
        "7",
    )
    assert invented.submission is not None
    assert invented.submission.thread_title == "Ada Quill", "a name the mail lacks names nothing"
    ports.sender = ("", "ada@synthetic.example")
    ports.sender = ("", "")
    titled = await service.submit(
        unnamed.model_copy(update={"source": None, "message_id": "immutable-3"}), "7"
    )
    assert titled.submission is not None
    title = titled.submission.thread_title
    assert len(title) <= 100 and title.endswith("\u2026") and title.startswith("Forecasting")


@pytest.mark.parametrize(
    ("decided", "sender"),
    [
        ("other", "no-reply@accounts.google.com"),
        ("project", "no-reply@accounts.google.com"),
        ("other", "google-workspace-alerts-noreply@google.com"),
        ("project", "workspace-noreply@google.com"),
        ("needs_person", "notices@bank.example"),
    ],
)
async def test_an_account_notice_goes_to_a_person_whatever_the_model_says(
    lead_sessions: async_sessionmaker[AsyncSession], decided: str, sender: str
) -> None:
    store, service, ports = await setup(lead_sessions, "active")
    ports.sender = ("Google", sender)

    result = await service.submit(draft(decided), "7")

    assert is_held(result)
    assert ports.writes == [], "no thread, no CRM record and no archive"
    assert is_held(await service.resume(result.id)) and ports.writes == []
    shown = submit_result(result, draft(decided), capture=False)
    assert shown.status == "held"
    assert shown.outcome.startswith("Recorded: a person must see this mail. Leave it unread")
    assert (await store.health())["status_counts"] == {"held": 1}
    # The release before this one stops at `rejected`: it never delivers a held mail.
    async with lead_sessions() as session:
        column = await session.scalar(
            text("SELECT status FROM lead_intakes WHERE tenant_id=:tenant"),
            {"tenant": store.tenant_id},
        )
    assert column == "rejected" == (await store.get(result.id)).status


async def test_a_replay_returns_the_first_record_whatever_the_draft_or_the_mail(
    lead_sessions: async_sessionmaker[AsyncSession],
) -> None:
    store, service, ports = await setup(lead_sessions)
    first = await service.submit(draft(), "7")
    request = httpx.Request("GET", "https://gmail.example/messages/immutable-1")
    ports.source_error = httpx.ConnectError("down", request=request)

    bare = LeadDraft(message_id="immutable-1", classification="project")
    replay = await service.submit(bare, "8")

    assert replay.id == first.id and replay.submission == first.submission
    assert (await store.health())["failed_submits_last_day"] == 0


async def test_a_failure_after_the_record_is_stored_is_not_a_failed_submit(
    lead_sessions: async_sessionmaker[AsyncSession],
) -> None:
    store, _, ports = await setup(lead_sessions, "active")
    calls: list[IntakeAccess] = []

    async def revoked_after_capture(access: IntakeAccess) -> None:
        calls.append(access)
        if len(calls) > 1:
            raise PermissionError("invoker_not_allowed")

    service = IntakeService(store, ports, revoked_after_capture, authorize_read=readable)
    with pytest.raises(PermissionError):
        await service.submit(draft(), "7")

    assert len(await store.list()) == 1, "the decision is stored"
    assert (await store.health())["failed_submits_last_day"] == 0


async def test_the_outcome_says_what_becomes_of_the_mail(
    lead_sessions: async_sessionmaker[AsyncSession],
) -> None:
    store, service, ports = await setup(lead_sessions)
    captured = await service.submit(draft(), "7")
    assert submit_outcome(captured, capture=True).endswith("nothing is posted.")
    await store.purge(datetime.now(UTC) + timedelta(days=91))
    expired = await service.submit(draft(), "7")
    assert expired.status == "expired"
    assert "expired" in submit_outcome(expired, capture=True)

    _, active, ports = await setup(lead_sessions, "active")
    manual = await active.submit(
        draft().model_copy(
            update={
                "source": LeadSource(
                    kind=LeadSourceKind.MANUAL, channel_id="2", message_id="registration-1"
                )
            }
        ),
        "7",
    )
    assert manual.status == "completed" and "archive" not in ports.writes
    assert "archived" not in submit_outcome(manual, capture=False)
    stalled = manual.model_copy(update={"status": "pending", "error_code": "provider_unavailable"})
    assert "retried by itself" in submit_outcome(stalled, capture=False)


async def test_a_refused_submit_is_recorded_and_health_shows_it(
    lead_sessions: async_sessionmaker[AsyncSession],
) -> None:
    store, service, ports = await setup(lead_sessions, "active")
    await service.scan()
    request = httpx.Request("GET", "https://gmail.example/messages/archived-a")
    ports.source_error = httpx.HTTPStatusError(
        "secret body", request=request, response=httpx.Response(503, request=request)
    )

    with pytest.raises(SubmitRefused) as refused:
        await service.submit(draft(message="archived-a"), "7")
    ports.source_error = LookupError("unknown encoding: x-Ada-SENTINEL")
    with capture_logs() as logs, pytest.raises(SubmitRefused):
        await service.submit(draft(message="archived-a"), "7")
    assert logs[-1]["code"] == "error_LookupError" and "SENTINEL" not in str(logs)
    with pytest.raises(SubmitRefused, match="message id"):
        await service.submit(LeadDraft(classification=DraftClassification.OTHER), "7")
    with pytest.raises(SubmitRefused, match="cannot be right"):
        await service.submit(
            LeadDraft(message_id="x" * (TEXT_LIMIT + 1), classification="other"), "7"
        )
    ports.source_error = None
    with pytest.raises(SubmitRefused, match="consulting, project, other or needs_person"):
        await service.submit(
            draft(message="archived-b").model_copy(update={"classification": "lead"}), "7"
        )
    with pytest.raises(SubmitRefused, match="thread_content"):
        await service.submit(
            draft(message="archived-b").model_copy(update={"thread_content": " "}), "7"
        )

    assert refused.value.code == "provider_http_503"
    assert "secret" not in refused.value.sentence and "503" not in refused.value.sentence
    async with lead_sessions() as session, session.begin():
        # One failure from before the last day; one discovery with no time, one 5 h old.
        await session.execute(
            text(
                "INSERT INTO lead_intake_failures (tenant_id, id, at, reason) "
                "VALUES (:tenant, gen_random_uuid(), now() - interval '25 hours', 'old')"
            ),
            {"tenant": store.tenant_id},
        )
        digests = (
            await session.scalars(
                text("SELECT source_digest FROM lead_mailbox_messages WHERE tenant_id=:tenant"),
                {"tenant": store.tenant_id},
            )
        ).all()
        await session.execute(
            text(
                "UPDATE lead_mailbox_messages SET discovered_at = CASE source_digest "
                "WHEN :old THEN now() - interval '5 hours' ELSE NULL END WHERE tenant_id=:tenant"
            ),
            {"tenant": store.tenant_id, "old": digests[0]},
        )
    health = await store.health()
    assert health["failed_submits_last_day"] == 6
    last = health["last_failed_submit"]
    assert isinstance(last, dict) and last["reason"] == "lead_dossier_required"
    assert health["unclassified_count"] == 2
    oldest = health["oldest_undecided_at"]
    assert isinstance(oldest, datetime)
    assert timedelta(hours=4) < datetime.now(UTC) - oldest < timedelta(hours=6)
    assert await store.list() == [] and ports.writes == []


async def test_capture_and_replay_preserve_original(
    lead_sessions: async_sessionmaker[AsyncSession],
) -> None:
    store, service, ports = await setup(lead_sessions)
    first = await service.submit(draft(), "7")
    ports.source_text = "changed provider text"
    replay = await service.submit(draft("other"), "8")
    assert replay.id == first.id
    assert replay.submission == first.submission
    assert replay.actor_id == "7"
    assert ports.writes == []
    assert len(await store.list()) == 1


@pytest.mark.parametrize(
    "step",
    [
        "starter",
        "thread",
        "dossier:0",
        "archive",
        "company",
        "contact",
        "deal",
        "association:companies",
    ],
)
async def test_uncertain_response_recovers_without_duplicates(
    lead_sessions: async_sessionmaker[AsyncSession], step: str
) -> None:
    store, service, ports = await setup(lead_sessions, "active")
    ports.fail_step = step
    first = await service.submit(draft(), "7")
    assert first.status == "pending"
    ports.fail_step = None
    results = await asyncio.gather(service.resume(first.id), service.resume(first.id))
    assert all(r.status in {"pending", "completed"} for r in results)
    assert (await service.resume(first.id)).status == "completed"
    assert ports.writes.count(step) == 1
    assert len(ports.writes) == 9
    assert (await store.get(first.id)).status == "completed"


async def test_uncertain_absence_never_blindly_reposts(
    lead_sessions: async_sessionmaker[AsyncSession],
) -> None:
    _, service, ports = await setup(lead_sessions, "active")
    ports.fail_step, ports.fail_before = "starter", True
    first = await service.submit(draft(), "7")
    ports.fail_step = None
    retry = await service.resume(first.id)
    assert retry.status == "review"
    assert retry.error_code == "uncertain_write"
    assert ports.writes == []


async def test_a_lead_sent_elsewhere_goes_to_a_person(
    lead_sessions: async_sessionmaker[AsyncSession],
) -> None:
    _, service, ports = await setup(lead_sessions, "active")
    ports.recipients = ("unrelated@example.test",)
    result = await service.submit(draft(), "7")
    assert is_held(result)
    assert result.submission is not None
    assert result.submission.reason == "A lead not sent to the intake addresses"
    assert ports.writes == []


#: A mail that holds the draft's sender and company, but not the quotes CRM needs.
TIED_UNVERIFIED = (
    "From: Ada <ada@synthetic.example>\nTo: intake@example.test\nSynthetic needs a project."
)


async def test_identity_review_still_delivers_draft(
    lead_sessions: async_sessionmaker[AsyncSession],
) -> None:
    _, service, ports = await setup(lead_sessions, "active")
    ports.source_text = TIED_UNVERIFIED
    result = await service.submit(draft(), "7")
    assert result.status == "review"
    assert result.error_code == "identity_review"
    assert ports.writes == ["starter", "thread", "dossier:0", "archive"]


@pytest.mark.parametrize(
    "mail",
    ["Uncertain original sender", "From: Ada <ada@synthetic.example>\nA project, please."],
    ids=["sender not in the mail", "company not in the mail"],
)
async def test_a_lead_not_tied_to_the_mail_posts_nothing_and_goes_to_a_person(
    lead_sessions: async_sessionmaker[AsyncSession], mail: str
) -> None:
    store, service, ports = await setup(lead_sessions, "active")
    ports.source_text = mail
    result = await service.submit(
        draft().model_copy(update={"company_name": "Acme Corp", "company_domain": "acme.example"}),
        "7",
    )
    assert is_held(result) and ports.writes == [], "no thread, no deal, no archive"
    assert result.submission is not None
    assert result.submission.reason == "The lead's sender or company is not in the mail"
    assert (await store.health())["status_counts"] == {"held": 1}


async def test_the_service_marks_a_non_lead_read_and_archives_it_once(
    lead_sessions: async_sessionmaker[AsyncSession],
) -> None:
    store, service, ports = await setup(lead_sessions, "active")
    ports.fail_step = "archive"  # the write lands, its answer is lost
    first = await service.submit(draft("other"), "7")
    assert first.archive_due and ports.writes == ["archive"], "an unconfirmed archive stays due"
    assert [r.id for r in await store.list(archive_due_only=True)] == [first.id]

    ports.fail_step = None
    retried = await service.resume(first.id)
    again = await service.resume(first.id)

    assert not retried.archive_due and not again.archive_due
    assert ports.writes == ["archive"], "recovered, never written twice"
    assert await store.list(archive_due_only=True) == []
    outcome = submit_outcome(retried, capture=False)
    assert outcome == "Recorded as not a lead. The service marks it read and archives it."


async def test_a_kept_sender_stays_in_the_inbox_and_capture_archives_nothing(
    lead_sessions: async_sessionmaker[AsyncSession],
) -> None:
    store, service, ports = await setup(lead_sessions, "active")
    await store.set_policy(IntakePolicy(inbox_senders=("@synthetic.example",)))
    kept = await service.submit(draft("other"), "7")
    assert not kept.archive_due and ports.writes == []
    assert submit_outcome(kept, capture=False).endswith("leaves it unread in the inbox.")

    captured_store, captured, ports = await setup(lead_sessions)
    record = await captured.submit(draft("other"), "7")
    assert not record.archive_due and ports.writes == [], "capture changes no mail, ever"
    assert (await captured_store.policy()) == IntakePolicy()
    assert submit_outcome(record, capture=True).endswith("only records for now: it stays put.")


async def test_a_due_archive_survives_a_revision_and_heeds_the_policy_and_erasure(
    lead_sessions: async_sessionmaker[AsyncSession],
) -> None:
    store, service, ports = await setup(lead_sessions, "active")
    ports.fail_step, ports.fail_before = "archive", True
    first = await service.submit(draft("other", "m-1"), "7")
    ports.sender = ("Bo", "bo@kept.example")
    kept = await service.submit(draft("other", "m-2"), "7")
    erased = await service.submit(draft("other", "m-3"), "9")
    assert first.archive_due and kept.archive_due and erased.archive_due
    assert ports.writes == []
    # A new revision (not a new mailbox), a sender kept since, and an erasure.
    config, credentials = await store.configuration()
    await store.configure(config.model_copy(update={"revision": 2}), credentials)
    await store.set_policy(IntakePolicy(inbox_senders=("kept.example",)))
    async with lead_sessions() as session, session.begin():
        await erase_actor(session, store.tenant_id, "9")
    ports.fail_step = None
    ports.replay_safe = lambda effect: effect.step == "archive"  # type: ignore[method-assign]
    for record in (first, kept, erased):
        await service.resume(record.id)
    assert ports.writes == ["archive"], "only the first: the kept and the erased are settled"
    assert await store.list(archive_due_only=True) == []


async def test_an_archive_left_uncertain_is_redone_after_a_crm_change(
    lead_sessions: async_sessionmaker[AsyncSession],
) -> None:
    store, service, ports = await setup(lead_sessions, "active")
    ports.fail_step, ports.fail_before = "archive", True
    record = await service.submit(draft("other"), "7")
    assert record.archive_due and ports.writes == []
    config, credentials = await store.configuration()
    await store.configure(
        config.model_copy(update={"revision": 2, "crm_connection_id": "hubspot-2"}), credentials
    )
    ports.fail_step = None
    ports.replay_safe = lambda effect: effect.step == "archive"  # type: ignore[method-assign]
    assert not (await service.resume(record.id)).archive_due
    assert ports.writes == ["archive"]


async def test_archive_retries_take_the_least_recently_tried_first(
    lead_sessions: async_sessionmaker[AsyncSession],
) -> None:
    store, service, ports = await setup(lead_sessions, "active")
    ports.fail_step, ports.fail_before = "archive", True
    a = await service.submit(draft("other", "m-1"), "7")
    b = await service.submit(draft("other", "m-2"), "7")
    assert [r.id for r in await store.list(archive_due_only=True)] == [a.id, b.id]
    await store.archive_tried(a.id)
    assert [r.id for r in await store.list(archive_due_only=True)] == [b.id, a.id]
    assert (await store.health())["archive_due_count"] == 2


async def test_a_deal_another_tool_makes_is_awaited_never_duplicated(
    lead_sessions: async_sessionmaker[AsyncSession],
) -> None:
    store, service, ports = await setup(lead_sessions, "active")
    await store.set_policy(IntakePolicy(deals_from_posts=True))
    first = await service.submit(draft(), "7")
    assert (first.status, first.error_code) == ("pending", "deal_waiting")
    assert "deal" not in ports.writes
    assert "retried by itself" in submit_outcome(first, capture=False)
    async with lead_sessions() as session, session.begin():
        await session.execute(
            text(
                "UPDATE lead_intake_effects SET created_at = now() - interval '2 hours' "
                "WHERE intake_id=:id AND step='starter'"
            ),
            {"id": first.id},
        )
    late = await service.resume(first.id)
    assert (late.status, late.error_code) == ("review", "deal_not_made")
    assert "deal" not in ports.writes


async def test_crm_paused_delivers_and_archives(
    lead_sessions: async_sessionmaker[AsyncSession],
) -> None:
    _, service, ports = await setup(lead_sessions, "crm_paused")
    result = await service.submit(draft(), "7")
    assert result.status == "pending"
    assert ports.writes == ["starter", "thread", "dossier:0", "archive"]


async def test_retention_keeps_only_tombstone_and_tenant_isolation(
    lead_sessions: async_sessionmaker[AsyncSession],
) -> None:
    store, service, ports = await setup(lead_sessions, "active")
    first = await service.submit(draft(), "7")
    async with lead_sessions() as session:
        row = (
            await session.execute(
                text(
                    "SELECT encrypted_payload, encrypted_raw FROM lead_intakes WHERE tenant_id=:tenant"
                ),
                {"tenant": store.tenant_id},
            )
        ).one()
        assert b"synthetic.example" not in bytes(row.encrypted_payload)
        assert row.encrypted_raw is not None
    await store.purge(datetime.now(UTC) + timedelta(days=8))
    async with lead_sessions() as session:
        assert (
            await session.execute(
                text("SELECT encrypted_raw FROM lead_intakes WHERE tenant_id=:tenant"),
                {"tenant": store.tenant_id},
            )
        ).scalar() is None
    other, _, _ = await setup(lead_sessions)
    with pytest.raises(ValueError, match="intake_not_found"):
        await other.get(first.id)
    assert await other.effect(first.id, "starter") is None
    await store.purge(datetime.now(UTC) + timedelta(days=91))
    tombstone = await store.get(first.id)
    assert tombstone.submission is None
    assert tombstone.progress.discord_message_id is None
    assert tombstone.actor_id is None
    replay = await service.submit(draft(), "7")
    assert replay.id == first.id and replay.status == "expired"
    assert ports.writes.count("starter") == 1
    assert await store.effect(first.id, "starter") is None


async def test_scan_failure_preserves_discoveries_without_checkpoint_skip(
    lead_sessions: async_sessionmaker[AsyncSession],
) -> None:
    store, service, ports = await setup(lead_sessions)
    ports.scan_fail = True
    failed = await service.scan()
    assert failed["error_code"] == "mailbox_scan_failed"
    assert failed["checkpoint"] is None
    assert failed["discovered"] == ["archived-a"]
    ports.scan_fail = False
    result = await service.scan()
    assert result["caught_up"] is True
    state = await store.mailbox((await store.configuration())[0])
    assert state.discovered == ["archived-a", "archived-b"]


async def test_resolution_audits_without_changing_source(
    lead_sessions: async_sessionmaker[AsyncSession],
) -> None:
    store, service, ports = await setup(lead_sessions, "active")
    ports.source_text = TIED_UNVERIFIED
    first = await service.submit(draft(), "7")
    result = await service.resolve(
        first.id,
        IntakeResolution(
            company_id="200",
            contact_id="201",
            evidence="Sales resolver verified original identity against source email.",
        ),
        "8",
    )
    assert result.status == "completed"
    assert result.submission == first.submission
    async with lead_sessions() as session:
        audit = (
            await session.execute(
                text(
                    "SELECT encrypted_resolution FROM lead_resolution_audit WHERE tenant_id=:tenant"
                ),
                {"tenant": store.tenant_id},
            )
        ).scalar_one()
    assert '"actor": "8"' in store.open(audit)
    assert "verified original identity" in store.open(audit)


async def test_privacy_erasure_and_retention_maintenance(
    lead_sessions: async_sessionmaker[AsyncSession],
) -> None:
    from daimon.core.stores.lead_intake import count_actor, erase_actor, purge_expired

    store, service, _ = await setup(lead_sessions, "active")
    first = await service.submit(draft(), "7")
    async with lead_sessions() as session, session.begin():
        assert await count_actor(session, store.tenant_id, "7") == 1
        assert await count_actor(session, store.tenant_id, "8") == 0
        assert await erase_actor(session, store.tenant_id, "7") == 1
    assert (await store.get(first.id)).status == "expired"
    assert await store.effect(first.id, "starter") is None
    second = await service.submit(draft(message="immutable-2"), "8")
    async with lead_sessions() as session, session.begin():
        await purge_expired(session, datetime.now(UTC) + timedelta(days=91))
    assert (await store.get(second.id)).submission is None


async def test_mode_cutover_and_configuration_revision(
    lead_sessions: async_sessionmaker[AsyncSession],
) -> None:
    store, service, ports = await setup(lead_sessions)
    first = await service.submit(draft(), "7")
    config, credentials = await store.configuration()
    await store.configure(config.model_copy(update={"mode": "active"}), credentials)
    assert (await service.resume(first.id)).status == "completed"
    assert ports.writes.count("starter") == 1
    with pytest.raises(ValueError, match="configuration_revision_must_increase"):
        await store.configure(config.model_copy(update={"channel_id": "different"}), credentials)


async def test_queue_and_scan_ignore_completed_history(
    lead_sessions: async_sessionmaker[AsyncSession],
) -> None:
    store, service, _ = await setup(lead_sessions, "active")
    first = await service.submit(draft(), "7")
    assert await store.list(pending_only=True) == []
    assert (await store.health())["status_counts"] == {"completed": 1}
    assert await store.list(after_id=first.id) == []
    config, credentials = await store.configuration()
    await store.configure(config.model_copy(update={"mode": "capture"}), credentials)
    pending = await service.submit(draft(message="archived-a"), "7")
    assert [r.id for r in await store.list(pending_only=True)] == [pending.id]
    scanned = await service.scan()
    assert scanned["discovered"] == ["archived-b"]


async def test_live_revocation_stops_next_effect(
    lead_sessions: async_sessionmaker[AsyncSession],
) -> None:
    store, _, ports = await setup(lead_sessions, "active")

    async def reauthorize(access: IntakeAccess) -> None:
        if access.create_thread:
            raise PermissionError("revoked")

    service = IntakeService(store, ports, reauthorize, authorize_read=readable)
    result = await service.submit(draft(), "7")
    assert result.status == "pending"
    assert ports.writes == ["starter"]


async def test_execution_grant_is_live_tenant_bound_and_revoked(
    lead_sessions: async_sessionmaker[AsyncSession],
) -> None:
    from daimon.core.execution_grant import current_execution
    from daimon.core.stores.execution_grants import execution_is_active, routine_execution
    from daimon.testing.factories import make_routine

    async with lead_sessions() as session, session.begin():
        tenant = await make_tenant(session)
        routine = await make_routine(session, tenant=tenant, created_by_user_id="7")
    from daimon.core._models import ExecutionGrant
    from daimon.core.turn.ceiling import LONGEST_TURN_CEILING_S

    lifetime_s = LONGEST_TURN_CEILING_S + 300
    started = datetime.now(UTC)
    async with routine_execution(
        lead_sessions, tenant.id, routine.id, lifetime_s=lifetime_s, started_private=False
    ):
        grant = current_execution.get()
        assert grant is not None
        async with lead_sessions() as session:
            assert await execution_is_active(session, tenant.id, routine.id, grant[1])
            row = await session.get(ExecutionGrant, (tenant.id, grant[1]))
            assert row is not None, "the grant is stored"
            assert row.expires_at >= started + timedelta(seconds=lifetime_s), (
                "the grant lasts as long as the fire may run, the longest time limit included"
            )
            assert not await execution_is_active(session, uuid4(), routine.id, grant[1])
    async with lead_sessions() as session:
        assert not await execution_is_active(session, tenant.id, routine.id, grant[1])
    assert current_execution.get() is None


async def test_partial_dossier_recovery_precedes_archive(
    lead_sessions: async_sessionmaker[AsyncSession],
) -> None:
    _, service, ports = await setup(lead_sessions, "active")
    prepared = draft().model_copy(update={"thread_content": "DRAFT reply. " * 400})
    ports.fail_step = "dossier:1"
    first = await service.submit(prepared, "7")
    assert first.status == "pending"
    assert "archive" not in ports.writes
    ports.fail_step = None
    assert (await service.resume(first.id)).status == "completed"
    assert ports.writes.count("dossier:0") == ports.writes.count("dossier:1") == 1
    assert ports.writes.index("dossier:2") < ports.writes.index("archive")


async def test_resolution_confirmation_is_tenant_opt_in(
    lead_sessions: async_sessionmaker[AsyncSession],
) -> None:
    from daimon.core.stores.lead_intake import confirmation_tools

    assert await confirmation_tools(lead_sessions, uuid4()) == frozenset()
    store, _, _ = await setup(lead_sessions)
    assert await confirmation_tools(lead_sessions, store.tenant_id) == frozenset(
        {"lead_intake_resolve"}
    )


async def test_resolution_cannot_approve_another_configuration_revision(
    lead_sessions: async_sessionmaker[AsyncSession],
) -> None:
    store, service, ports = await setup(lead_sessions)
    record = await service.submit(draft(), "7")
    config, credentials = await store.configuration()
    await store.configure(
        config.model_copy(update={"revision": 2, "portal_id": "different"}), credentials
    )
    with pytest.raises(ValueError, match="config_revision_review"):
        await service.resolve(
            record.id,
            IntakeResolution(
                company_id="200", evidence="Verified company selection for the original portal."
            ),
            "7",
        )
    assert ports.writes == []


async def test_manual_source_replay_is_independent_of_gmail_connection(
    lead_sessions: async_sessionmaker[AsyncSession],
) -> None:
    store, service, ports = await setup(lead_sessions)
    prepared = draft().model_copy(
        update={
            "source": LeadSource(kind=LeadSourceKind.MANUAL, channel_id="500", message_id="600")
        }
    )
    first = await service.submit(prepared, "7")
    config, credentials = await store.configuration()
    await store.configure(
        config.model_copy(update={"revision": 2, "source_connection_id": "gmail-new"}), credentials
    )
    replay = await service.submit(prepared, "7")
    assert replay.id == first.id
    assert ports.writes == []


async def test_gmail_tombstone_survives_connection_rename(
    lead_sessions: async_sessionmaker[AsyncSession],
) -> None:
    store, service, ports = await setup(lead_sessions, "active")
    first = await service.submit(draft(), "7")
    assert first.status == "completed"
    config, credentials = await store.configuration()
    renamed = config.model_copy(update={"revision": 2, "source_connection_id": "gmail-renamed"})
    await store.configure(renamed, credentials)
    assert await store.seen_source(renamed, "immutable-1")
    assert (await service.submit(draft(), "7")).id == first.id
    await store.purge(datetime.now(UTC) + timedelta(days=91))
    replay = await service.submit(draft(), "7")
    assert replay.id == first.id and replay.submission is None
    assert ports.writes.count("starter") == 1


async def test_resolution_cannot_recreate_data_after_actor_erasure(
    lead_sessions: async_sessionmaker[AsyncSession], monkeypatch: pytest.MonkeyPatch
) -> None:
    from daimon.core.stores.lead_intake import erase_actor

    store, service, _ = await setup(lead_sessions)
    record = await service.submit(draft(), "7")
    reached, release = asyncio.Event(), asyncio.Event()
    original = store.audit

    async def paused_audit(
        current: IntakeRecord,
        actor: str,
        before: str,
        after: str,
        *,
        effect_resolution: tuple[str, str | None] | None = None,
    ) -> None:
        reached.set()
        await release.wait()
        await original(current, actor, before, after, effect_resolution=effect_resolution)

    monkeypatch.setattr(store, "audit", paused_audit)
    resolution = asyncio.create_task(
        service.resolve(
            record.id,
            IntakeResolution(company_id="201", evidence="Human checked exact company record 201."),
            "8",
        )
    )
    await asyncio.wait_for(reached.wait(), 10)
    try:
        async with lead_sessions() as session, session.begin():
            assert await erase_actor(session, store.tenant_id, "7") == 1
    finally:
        release.set()
    with pytest.raises(ValueError, match="intake_erased_or_expired"):
        await resolution
    with pytest.raises(ValueError, match="intake_erased_or_expired"):
        await store.intent(record.id, "company", "stale")
    config, _ = await store.configuration()
    with pytest.raises(ValueError, match="intake_erased_or_expired"):
        await store.opportunity(config, record, "201", "stale personal description")
    async with lead_sessions() as session:
        for table in ("lead_resolution_audit", "lead_intake_effects", "lead_opportunities"):
            assert (
                await session.scalar(
                    text(f"SELECT count(*) FROM {table} WHERE tenant_id=:tenant"),
                    {"tenant": store.tenant_id},
                )
                == 0
            )
    assert (await store.get(record.id)).submission is None


async def test_unclassified_discovery_expires_from_health_and_resume(
    lead_sessions: async_sessionmaker[AsyncSession],
) -> None:
    store, service, _ = await setup(lead_sessions)
    scanned = await service.scan()
    assert isinstance(scanned["discovered"], Sized)
    assert len(scanned["discovered"]) == 2
    assert (await store.health())["unclassified_count"] == 2
    async with lead_sessions() as session, session.begin():
        state = await session.scalar(
            text("SELECT encrypted_state FROM lead_mailbox_states WHERE tenant_id=:tenant"),
            {"tenant": store.tenant_id},
        )
        assert state is not None and "archived-a" not in store.open(state)
        await session.execute(
            text(
                "UPDATE lead_mailbox_messages SET expires_at=now()-interval '1 second' WHERE tenant_id=:tenant"
            ),
            {"tenant": store.tenant_id},
        )
    assert (await store.health())["unclassified_count"] == 0
    assert (await store.mailbox((await store.configuration())[0])).discovered == []
    assert (await service.scan())["discovered"] == []
    await store.purge(datetime.now(UTC))
    config, _ = await store.configuration()
    assert await store.seen_source(config, "archived-a")
    async with lead_sessions() as session:
        rows = (
            await session.execute(
                text(
                    "SELECT encrypted_message_id, disposition, mailbox_key FROM lead_mailbox_messages WHERE tenant_id=:tenant"
                ),
                {"tenant": store.tenant_id},
            )
        ).all()
        assert len(rows) == 2
        assert all(row == (None, "expired", "") for row in rows)


async def test_preclassification_read_requires_live_discovery(
    lead_sessions: async_sessionmaker[AsyncSession],
) -> None:
    store, service, ports = await setup(lead_sessions)
    with pytest.raises(ValueError, match="unexpired_discovery_required"):
        await service.read_source("undiscovered")
    await service.scan()
    assert (await service.read_source("archived-a")).raw is None
    await store.purge(datetime.now(UTC) + timedelta(days=91))
    with pytest.raises(ValueError, match="unexpired_discovery_required"):
        await service.read_source("archived-a")
    assert ports.writes == []


async def test_read_source_refuses_mail_settled_while_the_mailbox_answers(
    lead_sessions: async_sessionmaker[AsyncSession],
) -> None:
    store, _, ports = await setup(lead_sessions)
    config, _ = await store.configuration()
    await store.set_policy(IntakePolicy(held_user_ids={"legal": ("42",)}))
    message = "18c2f0a1b2c3d4e5"
    await store.record_discovered(config, [message], uuid4())

    class SettlingMailbox(FakePorts):
        async def source(
            self, config: IntakeConfig, source: LeadSource, actor_id: str | None
        ) -> VerifiedSource:
            assert await store.capture_named_hold(config, source, "legal") is None
            return await super().source(config, source, actor_id)

    service = IntakeService(
        store, SettlingMailbox(ports.source_text), noop, authorize_read=readable
    )
    with pytest.raises(ValueError, match="^unexpired_discovery_required$"):
        await service.read_source(message)


async def test_thread_write_revocation_between_dossier_chunks_stops_resume(
    lead_sessions: async_sessionmaker[AsyncSession],
) -> None:
    store, _, ports = await setup(lead_sessions, "active")
    checked: list[str] = []

    async def authorize(access: IntakeAccess) -> None:
        if access.thread_id:
            checked.append(access.thread_id)
        if access.write and access.thread_id and "dossier:0" in ports.writes:
            raise PermissionError("thread_writers_none")

    service = IntakeService(store, ports, authorize, authorize_read=readable)
    result = await service.submit(
        draft().model_copy(update={"thread_content": "DRAFT: " + "x" * 4000}), "7"
    )
    assert result.status == "pending"
    assert checked and set(checked) == {result.progress.discord_thread_id}
    assert ports.writes == ["starter", "thread", "dossier:0"]
    with pytest.raises(PermissionError, match="thread_writers_none"):
        await service.resume(result.id)
    assert ports.writes == ["starter", "thread", "dossier:0"]


def _member_of(*readable: str) -> FakeChannels:
    return FakeChannels(frozenset(readable))


class FakeChannels:
    """Native facts where only `readable` channels grant view and history."""

    def __init__(self, readable: frozenset[str]) -> None:
        self.readable = readable

    async def channel(self, channel_id: str) -> NativeChannel | None:
        return NativeChannel(
            id=channel_id,
            guild_id="1",
            parent_id=None,
            category_id=None,
            is_text=True,
            is_thread=False,
            private_thread=False,
            everyone_can_view=False,
            can_view=channel_id in self.readable,
            can_read_history=channel_id in self.readable,
            in_thread_or_manages=True,
        )


def _as_reader(
    store: IntakeStore, service: IntakeService, native: FakeChannels, *, user: str = "7"
) -> IntakeService:
    """The same service, reading as `user` through the real read rule."""

    async def authorize_read(target: LeadReadTarget) -> None:
        config, _ = await store.configuration()
        reader = LeadReader(
            tenant_id=store.tenant_id,
            platform_user_id=user,
            facts=Membership(is_member=True, role_ids=("42",)),
            policy=TenantAccessPolicy(invoker_role_ids=("42",)),
            config=config,
            agent_id=config.agent_id,
        )
        await authorize_lead_read(target, reader, native)

    return IntakeService(store, service.ports, noop, authorize_read=authorize_read)


async def test_reconfiguring_the_sales_channel_never_moves_old_readers(
    lead_sessions: async_sessionmaker[AsyncSession],
) -> None:
    store, service, _ = await setup(lead_sessions)
    record = await service.submit(draft(), "7")
    assert record.destination is not None and record.destination.channel_id == "2"
    config, credentials = await store.configuration()
    await store.configure(config.model_copy(update={"revision": 2, "channel_id": "B"}), credentials)
    assert (await store.get(record.id)).destination == record.destination
    a_only = _as_reader(store, service, _member_of("2"))
    b_only = _as_reader(store, service, _member_of("B"))
    assert (await a_only.get(record.id)).submission == record.submission
    assert (await a_only.resume(record.id)).id == record.id
    for read in (b_only.get, b_only.resume):
        with pytest.raises(LeadReadDenied, match="sales_channel_history_required"):
            await read(record.id)
    # New captures snapshot the channel configured when they are accepted.
    newer = await service.submit(draft(message="immutable-2"), "7")
    assert newer.destination is not None and newer.destination.channel_id == "B"
    assert [r.id for r in await store.list(destination_channel_id="2")] == [record.id]
    # Erased or expired, the stub keeps its readers.
    await store.purge(datetime.now(UTC) + timedelta(days=91))
    stub = await store.get(record.id)
    assert stub.submission is None and stub.destination == record.destination
    with pytest.raises(LeadReadDenied):
        await b_only.get(record.id)
    assert (await a_only.get(record.id)).status == "expired"


async def test_adoption_never_moves_a_lead_to_another_channel(
    lead_sessions: async_sessionmaker[AsyncSession],
) -> None:
    store, service, _ = await setup(lead_sessions)
    record = await service.submit(draft(), "7")
    config, credentials = await store.configuration()
    moved = config.model_copy(update={"revision": 2, "channel_id": "B"})
    await store.configure(moved, credentials)
    with pytest.raises(ValueError, match="destination_change_not_adoptable"):
        await store.adopt(record.id, 2)
    assert (await store.get(record.id)).config_revision == 1
    await store.configure(
        moved.model_copy(update={"revision": 3, "channel_id": "2", "portal_id": "9"}), credentials
    )
    await store.adopt(record.id, 3)
    assert (await store.get(record.id)).config_revision == 3


async def test_a_resolver_added_later_cannot_read_or_resolve_without_history(
    lead_sessions: async_sessionmaker[AsyncSession],
) -> None:
    store, service, ports = await setup(lead_sessions)
    record = await service.submit(draft(), "7")
    config, credentials = await store.configuration()
    await store.configure(
        config.model_copy(update={"revision": 2, "resolver_user_ids": ("9",)}), credentials
    )
    late = _as_reader(store, service, _member_of(), user="9")
    with pytest.raises(LeadReadDenied):
        await late.get(record.id)
    with pytest.raises(LeadReadDenied):
        await late.resolve(
            record.id,
            IntakeResolution(company_id="200", evidence="Verified company selection by sales."),
            "9",
        )
    assert ports.writes == []
    assert (await store.get(record.id)).progress.selected_company_id is None


class ManyMessages(FakePorts):
    async def scan(
        self, config: IntakeConfig, start: datetime, end: datetime, cursor: str | None
    ) -> tuple[list[str], str | None]:
        page = int(cursor or 0)
        ids = [f"m-{n:03}" for n in range(page * 60, min(page * 60 + 60, 150))]
        return ids, (str(page + 1) if page < 2 else None)


async def test_renaming_the_connection_strands_no_discovery(
    lead_sessions: async_sessionmaker[AsyncSession],
) -> None:
    store, _, _ = await setup(lead_sessions)
    ports = ManyMessages("Genuine project enquiry")
    service = IntakeService(store, ports, noop, authorize_read=readable)
    first = await service.scan()
    assert isinstance(first["discovered"], Sized)
    assert first["has_more_discovered"] is True and len(first["discovered"]) == 100
    accepted = await service.submit(
        draft().model_copy(
            update={
                "source": LeadSource(
                    kind=LeadSourceKind.GMAIL, mailbox="owner@example.test", message_id="m-000"
                )
            }
        ),
        "7",
    )
    expiry = "SELECT source_digest, expires_at FROM lead_mailbox_messages WHERE tenant_id=:t"
    async with lead_sessions() as session:
        before = dict((await session.execute(text(expiry), {"t": store.tenant_id})).tuples().all())
    config, credentials = await store.configuration()
    renamed = config.model_copy(update={"revision": 2, "source_connection_id": "gmail-renamed"})
    await store.configure(renamed, credentials)
    again = await service.scan()
    pending = (await store.mailbox(renamed)).discovered
    assert sorted(pending) == [f"m-{n:03}" for n in range(1, 150)]
    assert again["discovered"] == pending[:100] and again["has_more_discovered"] is True
    assert (await store.health())["unclassified_count"] == 149
    async with lead_sessions() as session:
        after = dict((await session.execute(text(expiry), {"t": store.tenant_id})).tuples().all())
    assert after == before, "a rename extends no discovery's lifetime"
    replay = await service.submit(
        draft().model_copy(update={"source": accepted.submission.source}),  # type: ignore[union-attr]
        "7",
    )
    assert replay.id == accepted.id


async def test_manually_selected_company_without_name_uses_lead_deal_name(
    lead_sessions: async_sessionmaker[AsyncSession], monkeypatch: pytest.MonkeyPatch
) -> None:
    _, service, ports = await setup(lead_sessions, "active")
    effects: list[EffectRequest] = []
    original = ports.write

    async def capture(config: IntakeConfig, effect: EffectRequest) -> str:
        effects.append(effect)
        return await original(config, effect)

    monkeypatch.setattr(ports, "write", capture)
    result = await service.submit(draft().model_copy(update={"company_name": None}), "7")
    assert result.status == "review"
    result = await service.resolve(
        result.id,
        IntakeResolution(
            company_id="201",
            contact_id="202",
            evidence="Verified company 201 and contact 202 by hand.",
        ),
        "7",
    )
    assert result.status == "completed", result.error_code
    deal = next(effect for effect in effects if effect.step == "deal")
    assert deal.payload["name"] == "Lead: Forecast project"


async def test_a_chat_registration_without_an_address_still_posts_for_review(
    lead_sessions: async_sessionmaker[AsyncSession],
) -> None:
    """The mail tie is for mail: a registered chat message keeps its review path."""
    _, service, ports = await setup(lead_sessions, "active")
    ports.source_text = "Register this lead: Jane from Acme wants a forecasting project."
    manual = draft().model_copy(
        update={
            "source": LeadSource(kind=LeadSourceKind.MANUAL, channel_id="2", message_id="r-1"),
            "enquirer_email": None,
            "company_name": "Acme",
        }
    )
    result = await service.submit(manual, "7")
    assert (result.status, result.error_code) == ("review", "identity_review")
    assert ports.writes[:3] == ["starter", "thread", "dossier:0"]


def _resent_form(sender: str, subject: str) -> str:
    """A website form mail as a colleague resends it: the enquirer is in the body only."""
    return (
        f"From: {sender}\nTo: intake@example.test\nSubject: {subject}\n\n"
        "Name: Ada\nEmail: ada@synthetic.example\nCompany: Synthetic synthetic.example\n"
        "We would like help with a marketing mix model."
    )


def _form_draft(message: str) -> LeadDraft:
    return draft("consulting", message).model_copy(
        update={
            "enquirer_evidence": "Email: ada@synthetic.example",
            "company_evidence": "Company: Synthetic synthetic.example",
        }
    )


async def test_one_senders_later_lead_mails_join_the_thread_of_their_earlier_lead(
    lead_sessions: async_sessionmaker[AsyncSession],
) -> None:
    """A website form a colleague resent, the sender's reply, and the same form resent again
    from another address make one lead and one thread, not three."""
    store, service, ports = await setup(lead_sessions, "active")
    ports.sender = ("", "colleague@example.test")
    ports.source_text = _resent_form("colleague@example.test", "New Inquiry (resent): Ada")
    first = await service.submit(_form_draft("resent-1"), "7")
    assert first.status == "review", "a forwarded sender waits for a person before CRM"
    thread = first.progress.discord_thread_id
    assert thread and ports.writes == ["starter", "thread", "dossier:0", "archive"]

    for message, sender, mail in (
        ("reply-1", ("Ada", "ada@synthetic.example"), FIXTURES[-2]["text"]),
        (
            "resent-2",
            ("", "social@example.test"),
            _resent_form("social@example.test", "[Resent] New Inquiry: Ada"),
        ),
    ):
        ports.writes.clear()
        ports.sender, ports.source_text = sender, mail
        later = await service.submit(
            draft("consulting", message) if message == "reply-1" else _form_draft(message), "7"
        )
        assert later.submission is not None and later.submission.follow_up_of == first.id
        assert later.status == "completed", later.error_code
        assert ports.writes == ["follow_up:0", "archive"], "no thread, research or CRM"
        assert ports.threads["follow_up:0"] == thread
        assert ports.contents["follow_up:0"].startswith("**Another mail from this sender** (")
        assert later.progress.discord_thread_id == thread, "its readers are the thread's"
        assert later.research_state == "skipped"
        assert submit_outcome(later, capture=False).startswith("Added to the thread")
        assert submit_result(later, draft(), capture=False).status == "completed"
    assert (await store.get(first.id)).status == "review", "the earlier lead is untouched"

    ports.writes.clear()
    ports.source_text += "\nAlso Bo, Email: bo@synthetic.example"
    other = await service.submit(
        draft("project", "colleague-1").model_copy(
            update={
                "enquirer_email": "bo@synthetic.example",
                "enquirer_evidence": "Email: bo@synthetic.example",
            }
        ),
        "7",
    )
    assert other.submission is not None and other.submission.follow_up_of is None
    assert ports.writes[:2] == ["starter", "thread"], "one company may bring two people"


async def test_a_follow_up_waits_for_its_earlier_lead_or_becomes_a_lead_without_it(
    lead_sessions: async_sessionmaker[AsyncSession],
) -> None:
    store, service, ports = await setup(lead_sessions, "active")
    earlier = await service.decide(draft("project", "m-1"), "7")
    later = await service.submit(draft("project", "m-2"), "7")
    assert later.submission is not None and later.submission.follow_up_of == earlier.id
    assert (later.status, later.error_code) == ("pending", "earlier_lead_waiting")
    assert "adds it to that lead's thread" in submit_outcome(later, capture=False)
    assert submit_outcome(later, capture=True).endswith("nothing is posted.")
    assert ports.writes == [], "nothing is posted before the earlier lead has its thread"

    # Two mails of one new sender stored at once still make one lead.
    ports.source_text += "\nCc: di@synthetic.example"
    di = {"enquirer_email": "di@synthetic.example", "enquirer_evidence": "Cc: di@synthetic.example"}
    pair = await asyncio.gather(
        *(service.decide(draft("project", m).model_copy(update=di), "7") for m in ("d-1", "d-2"))
    )
    assert sorted(r.submission.follow_up_of is None for r in pair if r.submission) == [False, True]

    posted = await service.resume(earlier.id)
    assert read_target(await store.get(later.id)).thread_id == (
        posted.progress.discord_thread_id
    ), "before it posts, a follow-up's readers are its earlier lead's thread's"
    later = await service.resume(later.id)
    assert later.status == "completed"
    assert ports.threads["follow_up:0"] == posted.progress.discord_thread_id

    # An earlier lead that waits for a person before any thread holds nothing up.
    ports.source_text += "\nCc: cy@synthetic.example"
    cy = {"enquirer_email": "cy@synthetic.example", "enquirer_evidence": "Cc: cy@synthetic.example"}
    stuck = await service.decide(draft("project", "m-3").model_copy(update=cy), "7")
    waiting = await service.decide(draft("project", "m-4").model_copy(update=cy), "7")
    assert waiting.submission is not None and waiting.submission.follow_up_of == stuck.id
    ports.writes.clear()
    held = await store.get(stuck.id)
    held.status, held.error_code = "review", "uncertain_write"
    await store.save(held)

    alone = await service.resume(waiting.id)
    assert alone.submission is not None and alone.submission.follow_up_of is None
    assert alone.research_state is None, "no longer a follow-up's skipped research"
    assert ports.writes[:3] == ["starter", "thread", "dossier:0"], "a lead of its own"


async def test_only_a_mail_joins_an_earlier_lead_and_a_gone_thread_goes_to_a_person(
    lead_sessions: async_sessionmaker[AsyncSession],
) -> None:
    """A hand registration is a person's explicit new lead, and a routed enquiry keeps no
    sender: neither joins an earlier lead. A thread that is gone is never replaced silently."""
    store, service, ports = await setup(lead_sessions, "active")
    first = await service.submit(draft("project", "m-1"), "7")
    ports.writes.clear()
    manual = await service.submit(
        draft().model_copy(
            update={
                "source": LeadSource(kind=LeadSourceKind.MANUAL, channel_id="2", message_id="r-1")
            }
        ),
        "7",
    )
    assert manual.submission is not None and manual.submission.follow_up_of is None
    assert ports.writes[:2] == ["starter", "thread"]

    write = ports.write

    async def gone(config: IntakeConfig, effect: EffectRequest) -> str:
        if effect.step.startswith("follow_up:"):
            from daimon.core.lead_intake_service import ReviewRequired

            raise ReviewRequired("earlier_thread_unreachable")
        return await write(config, effect)

    dead = {first.progress.discord_thread_id}

    async def reads_live_threads(target: LeadReadTarget) -> None:
        if target.thread_id in dead:
            raise LeadReadDenied("dossier_thread_mismatch")

    ports.write = gone  # type: ignore[method-assign]
    service = IntakeService(store, ports, noop, authorize_read=reads_live_threads)
    later = await service.submit(draft("project", "m-2"), "7")
    assert later.submission is not None and later.submission.follow_up_of == first.id
    assert (later.status, later.error_code) == ("review", "earlier_thread_unreachable")
    assert "archive" not in ports.writes[-1:], "its mail stays in the inbox"

    async def no_thread(access: IntakeAccess) -> None:
        if access.thread_id:
            raise PermissionError("dossier_thread_mismatch")

    ports.write = write  # type: ignore[method-assign]
    third = await service.decide(draft("project", "m-3"), "7")
    with pytest.raises(PermissionError):
        # Only the routine's own run decides a thread is out of reach: a person's check raises.
        await IntakeService(store, ports, no_thread, authorize_read=readable).resume(third.id)
    run = WorkflowExecution(uuid4(), uuid4())
    checked = IntakeService(
        store, ports, no_thread, authorize_read=reads_live_threads, provenance=run
    )

    async def thread_unverified(access: IntakeAccess) -> None:
        if access.thread_id:
            raise FailedForNow("membership_unavailable")

    retrying = IntakeService(
        store, ports, thread_unverified, authorize_read=reads_live_threads, provenance=run
    )
    with pytest.raises(FailedForNow, match="membership_unavailable"):
        await retrying.resume(third.id)
    kept = await store.get(third.id)
    assert kept.status == "pending" and kept.submission.follow_up_of == first.id
    assert read_target(kept).thread_id == first.progress.discord_thread_id

    third = await checked.resume(third.id)
    assert (third.status, third.error_code) == ("review", "earlier_thread_unreachable")
    assert read_target(await store.get(third.id)).thread_id is None, "its owners can read it"

    # A follow-up stored before its earlier lead had a thread borrows that thread to be read
    # by, and gives it back when the thread is out of reach.
    plain = IntakeService(store, ports, noop, authorize_read=readable)
    ports.source_text += "\nCc: cy@synthetic.example"
    cy = {"enquirer_email": "cy@synthetic.example", "enquirer_evidence": "Cc: cy@synthetic.example"}
    root = await plain.decide(draft("project", "m-5").model_copy(update=cy), "7")
    deferred = await plain.decide(draft("project", "m-6").model_copy(update=cy), "7")
    dead.add((await plain.resume(root.id)).progress.discord_thread_id)
    deferred = await checked.resume(deferred.id)
    assert (deferred.status, deferred.error_code) == ("review", "earlier_thread_unreachable")


async def test_the_service_tells_each_person_once_and_names_no_mail_text(
    lead_sessions: async_sessionmaker[AsyncSession],
) -> None:
    store, service, ports = await setup(lead_sessions, "active")
    sent: list[tuple[LeadNotice, str]] = []
    answers: dict[str, Outcome] = {}

    async def send(notice: LeadNotice, recipient: str) -> Outcome:
        sent.append((notice, recipient))
        return answers.get(recipient, "sent")

    async def poll() -> int:
        return await poll_lead_notices_once(
            lead_sessions, store.fernet, send, now=datetime.now(UTC)
        )

    ports.sender = ("Google", "no-reply@accounts.google.com")
    held = await service.submit(draft("other"), "7")
    ports.sender = ("Bank", "notices@bank.example")
    secret = draft("needs_person", "m-2").model_copy(
        update={"reason": "Dispute INV-88 for Ada at acme.example"}
    )
    agent_held = await service.submit(secret, "7")
    ports.sender, ports.source_text = ("Ada", "ada@synthetic.example"), TIED_UNVERIFIED
    review = await service.submit(draft(message="immutable-3"), "7")
    assert is_held(held) and is_held(agent_held) and review.status == "review"
    assert await poll() == 0 and sent == [], "nobody to tell: no owner and no bound routine"

    await store.set_policy(IntakePolicy(owner_user_ids=("400", "401")))
    answers["401"] = "retry"  # 401's delivery fails for now; 400's lands
    assert await poll() == 3
    sent.clear()
    answers["401"] = "refused"  # 401 cannot get it: never tried again
    assert await poll() == 0 and {r for _, r in sent} == {"401"}
    sent.clear()
    assert await poll() == 0 and sent == [], "each person is told once"

    async with lead_sessions() as session:
        result = await session.execute(
            text("SELECT key, state FROM lead_intake_notices WHERE tenant_id=:t"),
            {"t": store.tenant_id},
        )
        states = {key: state for key, state in result.tuples()}
    assert sorted(set(states.values())) == ["refused", "sent"] and len(states) == 6


async def test_a_notice_holds_only_service_words_and_its_own_links(
    lead_sessions: async_sessionmaker[AsyncSession],
) -> None:
    store, service, ports = await setup(lead_sessions, "active")
    await store.set_policy(IntakePolicy(owner_user_ids=("400",)))
    ports.sender = ("Google", "no-reply@accounts.google.com")
    await service.submit(draft("other"), "7")
    ports.sender = ("Bank", "notices@bank.example")
    await service.submit(
        draft("needs_person", "m-2").model_copy(update={"reason": "Dispute INV-88 for Ada"}),
        "7",
    )
    ports.sender, ports.source_text = ("Ada", "ada@synthetic.example"), TIED_UNVERIFIED
    ports.fail_step, ports.fail_before = "starter", True
    stuck = await service.submit(draft(message="immutable-3"), "7")
    ports.fail_step = None
    assert (await service.resume(stuck.id)).status == "review", "review with no thread yet"
    async with lead_sessions() as session, session.begin():
        await set_dm_enabled(session, tenant_id=store.tenant_id, enabled=False)
    assert not await due_lead_notices(lead_sessions, store.fernet, now=datetime.now(UTC)), (
        "the workspace's private messages are off: nothing is told or claimed"
    )
    async with lead_sessions() as session, session.begin():
        await set_dm_enabled(session, tenant_id=store.tenant_id, enabled=True)
    notices = await due_lead_notices(lead_sessions, store.fernet, now=datetime.now(UTC))
    by_why = {n.facts[0]: n for n in notices}
    provider = by_why["A notice from the mail provider about this account."]
    assert provider.link == (
        "Open it in Gmail",
        "https://mail.google.com/mail/u/owner@example.test/#all/immutable-1",
    )
    assert "Lead intake's agent marked it for a person." in by_why
    assert not any("INV-88" in n.text or "Ada" in n.text for n in notices), "no agent text"
    review = next(n for n in notices if n.key.startswith("review:"))
    assert review.link is None and review.action.startswith("Run /leads in its channel")
    assert review.channel_id == provider.channel_id == "2", "only the sales channel's readers"
    assert review.text.split("\n\n")[0] == f"{review.headline}\n{review.action}"


async def test_late_mail_and_failing_runs_are_told_once_per_episode(
    lead_sessions: async_sessionmaker[AsyncSession],
) -> None:
    store, service, _ = await setup(lead_sessions)
    await store.set_policy(IntakePolicy(owner_user_ids=("400",)))
    config = (await store.configuration())[0]
    later = datetime.now(UTC) + timedelta(hours=1)  # every run below has finished by then

    async def due(at: datetime | None = None) -> dict[str, LeadNotice]:
        found = await due_lead_notices(lead_sessions, store.fernet, now=at or later)
        return {n.key.split(":")[0]: n for n in found}

    await service.scan()
    assert await due() == {}, "mail found an hour ago is not late"
    async with lead_sessions() as session, session.begin():
        await session.execute(
            text("UPDATE lead_mailbox_messages SET discovered_at = NULL WHERE tenant_id=:t"),
            {"t": store.tenant_id},
        )
    assert await due() == {}, "an undated row an older release wrote is dated when first seen"
    async with lead_sessions() as session, session.begin():
        await session.execute(
            text(
                "UPDATE lead_mailbox_messages SET discovered_at = now() - interval '4 hours' "
                "WHERE tenant_id=:t"
            ),
            {"t": store.tenant_id},
        )
    assert (await due())["undecided"].headline.startswith("2 mail(s) have waited over 3 hours")

    routine = uuid4()

    async def run(scan: str | None, refusal: str | None = None, recorded: bool = False) -> None:
        execution = uuid4()
        if scan:
            started = await store.start_scan(config, later, later, execution)
            if scan != "running":
                await store.finish_scan(started, 0, "x" if scan == "failed" else None)
        if refusal:
            await store.record_failure(None, refusal, (routine, execution))
        if recorded:
            other = IntakeService(
                store,
                FakePorts(FIXTURES[0]["text"]),
                noop,
                authorize_read=readable,
                provenance=(routine, execution),
            )
            await other.submit(draft("other", f"r-{execution}"), "7")

    for _ in range(2):  # a workflow run's lanes are not judged here
        await store.record_failure(None, "provider_http_503", WorkflowExecution(uuid4(), uuid4()))
    assert "failing" not in await due()
    await run("completed", "provider_http_503")
    await run(None, "classification_unknown")  # the agent's slip: not a failure
    assert "failing" not in await due()
    await run(None, "provider_http_503", recorded=True)  # it recorded mail: it worked
    await run("failed")
    assert "failing" not in await due(), "one failed run is not a streak"
    async with lead_sessions() as session, session.begin():
        owner = await make_routine(session, tenant=SimpleNamespace(id=store.tenant_id))  # pyright: ignore[reportArgumentType]
    async with routine_execution(
        lead_sessions, store.tenant_id, owner.id, lifetime_s=600, started_private=False
    ):
        from daimon.core.execution_grant import current_execution

        live = current_execution.get()
        assert live is not None
        live_scan = await store.start_scan(config, later, later, live[1])
        await store.finish_scan(live_scan, 0, "x")
        assert "failing" not in await due(datetime.now(UTC)), "a fire still going is not judged"
    await run("running")  # its fire ended with the scan unfinished: it died
    failing = (await due())["failing"]
    assert failing.failure and failing.key == "failing:open"


async def test_a_late_holder_never_undoes_the_delivery_that_took_its_claim_over(
    lead_sessions: async_sessionmaker[AsyncSession],
) -> None:
    store, _, _ = await setup(lead_sessions)
    tenant, key = store.tenant_id, "held:x:400"
    first = await claim_delivery(lead_sessions, tenant, key)
    assert first and await claim_delivery(lead_sessions, tenant, key) is None
    async with lead_sessions() as session, session.begin():
        await session.execute(
            text("UPDATE lead_intake_notices SET updated_at = now() - interval '20 minutes'")
        )
    second = await claim_delivery(lead_sessions, tenant, key)
    assert second and second != first, "a stale sending claim is taken over"
    await settle_delivery(lead_sessions, tenant, key, second, "sent")
    await settle_delivery(lead_sessions, tenant, key, first, "retry")
    async with lead_sessions() as session:
        state = await session.scalar(text("SELECT state FROM lead_intake_notices"))
    assert state == "sent", "the late first holder's retry changed nothing"


async def test_an_episode_ended_while_nobody_was_told_is_told_again(
    lead_sessions: async_sessionmaker[AsyncSession],
) -> None:
    store, service, _ = await setup(lead_sessions)
    sent: list[str] = []

    async def send(notice: LeadNotice, recipient: str) -> Outcome:
        sent.append(notice.key)
        return "sent"

    async def poll() -> None:
        await poll_lead_notices_once(lead_sessions, store.fernet, send, now=datetime.now(UTC))

    async def late(hours: int) -> None:
        async with lead_sessions() as session, session.begin():
            await session.execute(
                text(
                    "UPDATE lead_mailbox_messages SET discovered_at = now() - make_interval("
                    "hours => :h), disposition = 'discovered' WHERE tenant_id=:t"
                ),
                {"t": store.tenant_id, "h": hours},
            )

    await service.scan()
    await store.set_policy(IntakePolicy(owner_user_ids=("400",)))
    await late(4)
    await poll()
    await store.set_policy(IntakePolicy())  # owners gone, then the backlog clears
    await late(0)
    await poll()
    await store.set_policy(IntakePolicy(owner_user_ids=("400",)))
    await late(4)
    await poll()
    assert sent == ["undecided:open", "undecided:open"], "the second episode is told too"


async def test_an_older_notice_is_never_crowded_out_by_newer_ones_already_told(
    lead_sessions: async_sessionmaker[AsyncSession], monkeypatch: pytest.MonkeyPatch
) -> None:
    import daimon.core.lead_intake_notices as notices

    monkeypatch.setattr(notices, "_CANDIDATES", 1)
    store, service, ports = await setup(lead_sessions, "active")
    await store.set_policy(IntakePolicy(owner_user_ids=("400",)))
    ports.sender = ("Google", "no-reply@accounts.google.com")
    older = await service.submit(draft("other", "m-1"), "7")
    newer = await service.submit(draft("other", "m-2"), "7")
    told: list[str] = []

    async def send(notice: LeadNotice, recipient: str) -> Outcome:
        told.append(notice.key)
        return "sent"

    for _ in range(2):
        await poll_lead_notices_once(lead_sessions, store.fernet, send, now=datetime.now(UTC))
    assert told == [f"held:{newer.id}", f"held:{older.id}"]


async def test_a_run_whose_scan_may_still_finish_neither_ends_nor_repeats_an_episode(
    lead_sessions: async_sessionmaker[AsyncSession],
) -> None:
    store, _, _ = await setup(lead_sessions)
    await store.set_policy(IntakePolicy(owner_user_ids=("400",)))
    config = (await store.configuration())[0]
    told: list[str] = []

    async def send(notice: LeadNotice, recipient: str) -> Outcome:
        told.append(notice.key)
        return "sent"

    async def poll(at: datetime) -> None:
        await poll_lead_notices_once(lead_sessions, store.fernet, send, now=at)

    routine = uuid4()
    for _ in range(2):
        await store.record_failure(None, "provider_http_503", (routine, uuid4()))
    now = datetime.now(UTC)
    await poll(now)
    assert told == ["failing:open"]
    await store.start_scan(config, now, now, uuid4())  # a fire ended mid-scan, just now
    await poll(now + timedelta(minutes=1))
    await store.record_failure(None, "provider_http_503", (routine, uuid4()))  # a newer run
    await poll(now + timedelta(minutes=2))
    await poll(now + timedelta(minutes=45))  # the scan never finished: a third failure
    assert told == ["failing:open"], "one episode, told once"


async def test_a_routed_enquiry_posts_in_its_routes_channel_and_makes_no_crm_records(
    lead_sessions: async_sessionmaker[AsyncSession],
) -> None:
    store, service, ports = await setup(lead_sessions, "active")
    course = IntakeRoute(name="course", channel_id="77", notifier_user_ids=("500",))
    await store.set_policy(IntakePolicy(routes=(course,)))
    seen: list[EffectRequest] = []
    write = ports.write

    async def recording(config: IntakeConfig, effect: EffectRequest) -> str:
        seen.append(effect)
        return await write(config, effect)

    ports.write = recording  # type: ignore[method-assign]
    ports.recipients = ("courses@example.test",)  # another team's own address is fine
    routed = draft("routed").model_copy(update={"route": "course", "enquirer_name": "Ada"})
    # The routine's draft names no sender or company: a routed enquiry needs none.
    bare = LeadDraft(
        message_id="m-bare",
        classification="routed",
        route="course",
        opportunity_description="Two seats on the next course",
        thread_content="The enquiry, and a draft reply.",
    )
    assert (await service.submit(bare, "7")).status == "completed", "routed, not held"
    assert ports.writes == ["starter", "thread", "dossier:0", "archive"]
    assert {e.payload.get("channel") for e in seen if e.step != "archive"} == {"77"}
    seen.clear()
    ports.writes.clear()

    result = await service.submit(routed, "7")

    assert result.status == "completed"
    assert ports.writes == ["starter", "thread", "dossier:0", "archive"], "no CRM records"
    assert result.destination is not None and result.destination.channel_id == "77"
    assert result.route is not None and result.route.notifier_user_ids == ("500",)
    assert result.submission is not None
    assert result.submission.thread_content.startswith("<@500>\n\n"), "the route's people"
    assert {e.payload.get("channel") for e in seen if e.step != "archive"} == {"77"}
    assert all(e.payload.get("notify") == '["500"]' for e in seen if e.step != "archive")
    assert submit_outcome(result, capture=False).startswith("Recorded and posted to its team's")
    evidence = result.submission.evidence
    assert evidence.enquirer_name is None, "no name the mail was not checked for"
    assert not evidence.identity_verified and evidence.enquirer_email is None, (
        "no CRM identity: a release that knows no routes stops before CRM"
    )
    with pytest.raises(SubmitRefused, match="route is not set up"):
        await service.submit(
            routed.model_copy(update={"route": "nope", "source": None, "message_id": "m-9"}),
            "7",
        )
    with pytest.raises(ValueError, match="route_is_sales_channel"):
        await store.set_policy(
            IntakePolicy(routes=(course.model_copy(update={"channel_id": "2"}),))
        )


async def test_a_routed_enquiry_keeps_its_route_whatever_another_release_or_the_policy_does(
    lead_sessions: async_sessionmaker[AsyncSession],
) -> None:
    store, service, ports = await setup(lead_sessions, "active")
    course = IntakeRoute(name="course", channel_id="77", notifier_user_ids=("500",))
    await store.set_policy(IntakePolicy(routes=(course,)))
    ports.fail_step, ports.fail_before = "starter", True
    stuck = await service.submit(draft("routed").model_copy(update={"route": "course"}), "7")
    assert stuck.status == "pending" and stuck.config_revision == 0, "the release before refuses"
    # The release before saves the payload without the fields it does not know.
    async with lead_sessions() as session:
        row = (
            await session.execute(
                text("SELECT encrypted_payload FROM lead_intakes WHERE id=:id"), {"id": stuck.id}
            )
        ).scalar_one()
    payload = json.loads(store.open(row))
    payload["submission"] = {
        k: v for k, v in payload["submission"].items() if k not in ("route", "keep_in_inbox")
    }
    async with lead_sessions() as session, session.begin():
        await session.execute(
            text("UPDATE lead_intakes SET encrypted_payload=:p WHERE id=:id"),
            {"p": store.seal(json.dumps(payload)), "id": stuck.id},
        )
    # A route removed and a new revision after capture change nothing for it.
    await store.set_policy(IntakePolicy())
    config, credentials = await store.configuration()
    await store.configure(config.model_copy(update={"revision": 2}), credentials)
    assert [
        r.id
        for r in await store.list(pending_only=True, destination_channel_id="2", config_revision=2)
    ] == [stuck.id], "the queue lists it"
    ports.fail_step = None
    ports.replay_safe = lambda effect: effect.step != "deal"  # type: ignore[method-assign]
    done = await service.resume(stuck.id)
    assert done.status == "completed" and "deal" not in ports.writes


@pytest.mark.parametrize(
    ("classification", "kind", "name", "kept", "held"),
    [
        ("other", "application/pdf", "terms.pdf", False, True),
        ("other", "application/rtf", "terms.rtf", False, True),
        ("other", "application/octet-stream", "terms.rtf", False, True),
        ("other", "message/rfc822", None, False, True),
        ("other", "application/x-unknown", "data.bin", False, True),
        ("other", "image/png", "terms.pdf", False, True),
        ("other", "application/pdf", "photo.png", False, True),
        ("other", "image/png", "photo.png", False, False),
        ("other", "text/calendar", "invite.ics", False, False),
        ("other", "application/pgp-signature", "signature.asc", False, False),
        ("other", "application/pgp-keys", "key.asc", False, False),
        ("other", "text/vcard", "person.vcf", False, False),
        ("other", None, None, False, False),
        ("other", "application/pdf", "terms.pdf", True, False),
        ("other", "application/pdf", "provider.pdf", False, True),
        ("needs_person", "application/pdf", "terms.pdf", False, True),
        ("project", "application/pdf", "terms.pdf", False, False),
    ],
)
async def test_other_mail_with_an_unread_part_uses_existing_hold_only_if_archive_was_due(
    lead_sessions: async_sessionmaker[AsyncSession],
    classification: str,
    kind: str | None,
    name: str | None,
    kept: bool,
    held: bool,
) -> None:
    store, service, ports = await setup(lead_sessions, "active")
    if kept:
        await store.set_policy(IntakePolicy(inbox_senders=("@synthetic.example",)))

    class MailPorts(FakePorts):
        async def source(
            self, config: IntakeConfig, source: LeadSource, actor_id: str | None
        ) -> VerifiedSource:
            verified = await super().source(config, source, actor_id)
            items = (EmailAttachment(name=name, kind=kind),) if kind else ()
            part = EmailMessage()
            if kind:
                part["Content-Type"] = kind
            if name:
                part["Content-Disposition"] = f'attachment; filename="{name}"'
            return verified.model_copy(
                update={
                    "attachments": items,
                    "has_unread_part_to_hold": bool(kind)
                    and _part_counts_for_hold(_part_hold_facts(part), pruned=True),
                }
            )

    mail_ports = MailPorts(ports.source_text + " A detailed ordinary message." * 20)
    if name == "provider.pdf":
        mail_ports.sender = ("Provider", "no-reply@accounts.google.com")
    service = IntakeService(store, mail_ports, noop, authorize_read=readable)
    result = await service.submit(draft(classification), "7")
    assert is_held(result) is held
    if classification == "other" and held:
        assert result.submission is not None and result.submission.reason == (
            "A notice from the mail provider about this account"
            if name == "provider.pdf"
            else "A mail part could not be read by lead intake"
        )
        assert mail_ports.writes == []
    elif classification == "other":
        assert mail_ports.writes == ([] if kept else ["archive"])
    elif classification == "needs_person":
        assert result.submission is not None and result.submission.reason != (
            "A mail part could not be read by lead intake"
        )
    else:
        assert result.submission is not None and result.submission.needs_person is False


async def test_capture_mode_does_not_hold_or_notify_for_an_unread_part(
    lead_sessions: async_sessionmaker[AsyncSession],
) -> None:
    store, _, ports = await setup(lead_sessions, "capture")
    await store.set_policy(IntakePolicy(owner_user_ids=("400",)))

    class MailPorts(FakePorts):
        async def source(
            self, config: IntakeConfig, source: LeadSource, actor_id: str | None
        ) -> VerifiedSource:
            verified = await super().source(config, source, actor_id)
            return verified.model_copy(
                update={
                    "attachments": (EmailAttachment(name="terms.pdf", kind="application/pdf"),),
                    "has_unread_part_to_hold": True,
                }
            )

    service = IntakeService(store, MailPorts(ports.source_text), noop, authorize_read=readable)
    record = await service.submit(draft("other"), "7")
    assert not is_held(record)
    assert record.submission is not None and not record.submission.needs_person
    assert not record.archive_due
    assert not await due_lead_notices(lead_sessions, store.fernet, now=datetime.now(UTC))


async def test_unread_part_uses_the_real_held_notice_without_mail_details(
    lead_sessions: async_sessionmaker[AsyncSession],
) -> None:
    store, _, ports = await setup(lead_sessions, "active")
    await store.set_policy(IntakePolicy(owner_user_ids=("400",)))
    secret_text = "Private mail content that must stay out of the notice"
    secret_name = "private-contract.pdf"

    class MailPorts(FakePorts):
        async def source(
            self, config: IntakeConfig, source: LeadSource, actor_id: str | None
        ) -> VerifiedSource:
            verified = await super().source(config, source, actor_id)
            return verified.model_copy(
                update={
                    "attachments": (EmailAttachment(name=secret_name, kind="application/pdf"),),
                    "has_unread_part_to_hold": True,
                }
            )

    service = IntakeService(
        store, MailPorts(ports.source_text + secret_text), noop, authorize_read=readable
    )
    record = await service.submit(draft("other"), "7")
    assert is_held(record)
    notices = await due_lead_notices(lead_sessions, store.fernet, now=datetime.now(UTC))
    assert len(notices) == 1
    notice = notices[0]
    assert notice.facts == ("A mail part could not be read by lead intake.",)
    assert notice.recipient_ids == ("400",)
    assert notice.link is not None and "immutable-1" in notice.link[1]
    shown = notice.text + notice.link[0] + notice.link[1]
    assert secret_text not in shown and secret_name not in shown


async def test_a_route_guards_its_channel_and_the_sales_channel(
    lead_sessions: async_sessionmaker[AsyncSession],
) -> None:
    store, _, ports = await setup(lead_sessions, "active")
    course = IntakeRoute(name="course", channel_id="77", notifier_user_ids=("500",))
    await store.set_policy(IntakePolicy(routes=(course,)))

    async def no_route_channel(access: IntakeAccess) -> None:
        if access.channel_id == "77":
            raise PermissionError("restricted_sales_channel_required")

    guarded = IntakeService(store, ports, no_route_channel, authorize_read=readable)
    closed = await guarded.submit(draft("routed").model_copy(update={"route": "course"}), "7")
    assert is_held(closed) and ports.writes == [], "nothing posted: a person is told why"
    assert closed.submission is not None and closed.submission.reason == ROUTE_CLOSED
    assert closed.route is None and closed.destination is not None
    assert closed.destination.channel_id == "2"

    async def drops(access: IntakeAccess) -> None:
        if access.channel_id == "77":
            raise RuntimeError("Server disconnected")  # a passing failure, not a refusal

    passing = IntakeService(store, ports, drops, authorize_read=readable)
    with pytest.raises(SubmitRefused):
        await passing.submit(draft("routed", "m-drop").model_copy(update={"route": "course"}), "7")
    assert (await store.health())["status_counts"].get("held") == 1, "nothing held for it"

    config, credentials = await store.configuration()
    with pytest.raises(ValueError, match="sales_channel_is_a_route"):
        await store.configure(
            config.model_copy(update={"revision": 2, "channel_id": "77"}), credentials
        )
    service = IntakeService(store, ports, noop, authorize_read=readable)
    ports.fail_step, ports.fail_before = "starter", True
    routed = await service.submit(
        draft("routed", "m-adopt").model_copy(update={"route": "course"}), "7"
    )
    with pytest.raises(ValueError, match="routed_enquiry_not_adoptable"):
        await store.adopt(routed.id, config.revision)


@pytest.mark.parametrize(
    ("case", "classification"),
    [
        ("provider", "needs_person"),
        ("elsewhere", "project"),
        ("long", "project"),
        ("unread", "other"),
        ("closed", "routed"),
        ("unverified", "project"),
        ("enquiry", "project"),
    ],
)
async def test_only_the_steps_own_hold_classification_can_use_a_kind(
    lead_sessions: async_sessionmaker[AsyncSession],
    case: str,
    classification: str,
) -> None:
    store, _, ports = await setup(lead_sessions, "active")
    await store.set_policy(
        IntakePolicy.model_validate(
            {
                "held_user_ids": {"legal": ["42"]},
            }
        )
    )

    fetched: list[str] = []

    class MailPorts(FakePorts):
        async def source(
            self, config: IntakeConfig, source: LeadSource, actor_id: str | None
        ) -> VerifiedSource:
            fetched.append(source.message_id)
            verified = await super().source(config, source, actor_id)
            return verified.model_copy(
                update={
                    "attachments": (EmailAttachment(name="terms.pdf", kind="application/pdf"),),
                    "has_unread_part_to_hold": True,
                }
            )

    mail = MailPorts(ports.source_text)
    if case == "provider":
        mail.sender = ("Provider", "no-reply@accounts.google.com")

    config, _ = await store.configuration()
    service = IntakeService(store, mail, noop, authorize_read=readable)
    classified = draft(classification).model_copy(
        update={
            "thread_content": "A document is attached and was not read.\nDRAFT reply: Thank you.",
        }
    )
    assert classified.source is not None
    if classification != "needs_person":
        with pytest.raises(SubmitRefused) as refused:
            await service.decide_in_step(classified, "7", "legal", config)
        assert refused.value.code == "held_kind_invalid"
        assert fetched == []
        assert await store.existing(classified.source) is None
    else:
        result = await service.decide_in_step(classified, "7", "legal", config)
        assert isinstance(result, IntakeRecord)
        assert result.submission is not None
        assert (result.status, result.submission.reason, result.submission.needs_person) == (
            "rejected",
            "A notice from the mail provider about this account",
            True,
        )
        assert not result.archive_due
    if case == "enquiry":
        result = await service.decide_in_step(classified, "7", None, config)
        assert isinstance(result, IntakeRecord)
        assert result.status == "pending"
        assert result.submission is not None
        assert "A document is attached and was not read." in result.submission.thread_content
        assert fetched == [classified.source.message_id]
    assert await store.named_receipt(store.digest_of(classified.source)) is None
    assert mail.writes == []


async def test_decision_rechecks_settlement_when_the_preview_was_stale(
    lead_sessions: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from daimon.core.lead_intake import NamedHoldReceipt

    store, service, _ = await setup(lead_sessions)
    config, _ = await store.configuration()
    await store.set_policy(IntakePolicy(held_user_ids={"legal": ("42",)}))
    classified = draft("needs_person", "18c2f0a1b2c3d4e5")
    assert classified.source is not None
    source = classified.source
    assert await store.capture_named_hold(config, source, "legal") is None

    async def stale_existing(source: LeadSource) -> None:
        return None

    async def stale_settlement(digest: str) -> None:
        return None

    with monkeypatch.context() as patch:
        patch.setattr(store, "existing", stale_existing)  # patch-ok: simulate a stale pre-lock read
        patch.setattr(
            store, "settled_without_record", stale_settlement
        )  # patch-ok: stale pre-lock read
        assert isinstance(
            await service.decide_in_step(classified, "7", None, config), NamedHoldReceipt
        )
        with pytest.raises(SubmitRefused) as refused:
            await service.decide(classified, "7")
        assert refused.value.code == "mail_already_settled"
    assert await store.existing(source) is None


async def test_step_decisions_need_read_access_before_fetch_or_receipt(
    lead_sessions: async_sessionmaker[AsyncSession],
) -> None:
    store, _, ports = await setup(lead_sessions)
    config, _ = await store.configuration()
    await store.set_policy(IntakePolicy(held_user_ids={"legal": ("42",)}))
    discovered = draft("needs_person", "18c2f0a1b2c3d4e5")
    held = draft("needs_person", "18c2f0a1b2c3d4e6")
    assert discovered.source is not None and held.source is not None
    await store.record_discovered(config, [discovered.source.message_id], uuid4())
    assert await store.capture_named_hold(config, held.source, "legal") is None
    fetched: list[str] = []

    class Mailbox(FakePorts):
        async def source(
            self, config: IntakeConfig, source: LeadSource, actor_id: str | None
        ) -> VerifiedSource:
            fetched.append(source.message_id)
            return await super().source(config, source, actor_id)

    async def deny(target: LeadReadTarget) -> None:
        raise LeadReadDenied("sales_channel_history_required")

    service = IntakeService(store, Mailbox(ports.source_text), noop, authorize_read=deny)
    for classified in (discovered, held):
        with pytest.raises(SubmitRefused) as refused:
            await service.decide_in_step(classified, "7", None, config)
        assert refused.value.access is True
        assert fetched == []
        assert classified.source is not None
        assert await store.existing(classified.source) is None

    result = await service.decide(discovered, "7")
    assert result.status == "rejected"
    assert await store.existing(discovered.source) == result
    assert fetched == ["18c2f0a1b2c3d4e5"]


@pytest.mark.parametrize(
    ("case", "expected_access", "expected_passing"),
    [("tool-error", True, False), ("failed-for-now", False, True)],
)
async def test_step_read_failures_are_classified_before_deciding(
    lead_sessions: async_sessionmaker[AsyncSession],
    case: str,
    expected_access: bool,
    expected_passing: bool,
) -> None:
    from daimon.core.lead_intake_workflow import MailboxClaim
    from daimon.core.stores import workflow_runs
    from daimon.core.stores.tenants import get_tenant
    from daimon.core.workflows import runs, step_tools
    from daimon.testing.workflows import make_world
    from fastmcp.exceptions import ToolError

    store, _, ports = await setup(lead_sessions)
    async with lead_sessions() as session:
        tenant = await get_tenant(session, store.tenant_id)
        assert tenant is not None
        world = await make_world(
            session,
            {"decide": {"kind": "agent", "instructions": "Decide."}},
            "decide",
            tenant=tenant,
        )
    run = await world.run()
    claimed = await world.claim(run.id, "decide")
    async with lead_sessions() as session:
        attempt = await workflow_runs.running_attempt(session, claimed.step.id)
    assert attempt is not None
    claim = MailboxClaim(claimed.step, attempt.id)

    async def before_decision(session: AsyncSession) -> None:
        await claim.require(lead_sessions, transaction=session)

    async def deny(target: LeadReadTarget) -> None:
        if case == "tool-error":
            raise ToolError("sales_channel_history_required")
        raise FailedForNow("membership_unavailable")

    decision_store = IntakeStore(
        lead_sessions,
        store.fernet,
        store.tenant_id,
        before_decision=before_decision,
    )
    service = IntakeService(decision_store, ports, noop, authorize_read=deny)
    classified = draft("needs_person", "18c2f0a1b2c3d4e5")
    assert classified.source is not None
    config, _ = await store.configuration()
    await store.record_discovered(config, ["18c2f0a1b2c3d4e5"], uuid4())
    with pytest.raises(SubmitRefused) as refused:
        await service.decide_in_step(classified, "7", None, config)
    assert refused.value.access is expected_access
    assert refused.value.passing is expected_passing
    assert await store.existing(classified.source) is None
    async with lead_sessions() as session:
        current = await workflow_runs.get_step(session, claimed.step.id)
        assert current is not None and current.status == "running"
        assert (
            await step_tools.recorded(
                session,
                run_id=run.id,
                key=runs.key_of(claimed.step),
                attempt_id=attempt.id,
            )
            is None
        )


async def test_decide_stores_a_decision_and_resume_delivers_it(
    lead_sessions: async_sessionmaker[AsyncSession],
) -> None:
    _, service, ports = await setup(lead_sessions, "active")
    decided = await service.decide(draft(), "7")
    assert decided.status == "pending" and ports.writes == [], "a decision has no effect yet"
    assert (await service.decide(draft(), "7")).id == decided.id, "deciding again replays"
    delivered = await service.resume(decided.id)
    assert "starter" in ports.writes and delivered.progress.discord_thread_id


@pytest.mark.parametrize("unchecked", [False, True], ids=["refused", "access-unchecked"])
async def test_a_resume_batch_isolates_a_refused_record_and_says_what_waits(
    lead_sessions: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
    unchecked: bool,
) -> None:
    _, service, _ = await setup(lead_sessions, "active")

    @contextlib.asynccontextmanager
    async def reads() -> AsyncIterator[AuthorizeRead]:
        yield readable

    first = await service.decide(draft(message="m-a"), "7")
    second = await service.decide(draft(message="m-b"), "7")

    class Refused(Exception):
        pass

    resume = service._resume  # pyright: ignore[reportPrivateUsage]

    async def refusing(intake_id: UUID) -> IntakeRecord:
        if intake_id == first.id:
            raise FailedForNow("membership_unavailable") if unchecked else Refused
        return await resume(intake_id)

    with monkeypatch.context() as patched:
        patched.setattr(service, "_resume", refusing)
        batch = await service.resume_batch(reads, skip=(Refused,))
    assert [r.id for r in batch.results] == [second.id], "one refusal never stops the others"
    assert batch.last_id == second.id, "the next page starts after it"
    assert batch.failed == int(unchecked), "only a failed check asks for another try"
    assert not batch.has_more_pending and not batch.has_more_archives
    assert (await service.resume_batch(reads, skip=(), limit=0)).has_more_pending


async def test_a_resume_batch_takes_a_lead_then_an_archive_in_turns(
    lead_sessions: async_sessionmaker[AsyncSession], monkeypatch: pytest.MonkeyPatch
) -> None:
    """Archive retries never use up a deadline before a ready lead gets its turn."""
    _, service, _ = await setup(lead_sessions, "active")
    lead = await service.decide(draft(message="m-lead"), "7")
    other = await service.decide(draft("other", "m-other"), "7")
    order: list[UUID] = []
    resume = service._resume  # pyright: ignore[reportPrivateUsage]

    async def recording(intake_id: UUID) -> IntakeRecord:
        order.append(intake_id)
        return await resume(intake_id)

    @contextlib.asynccontextmanager
    async def reads() -> AsyncIterator[AuthorizeRead]:
        yield readable

    monkeypatch.setattr(service, "_resume", recording)
    await service.resume_batch(reads, skip=())
    assert order == [lead.id, other.id], "a lead first, then an archive retry"

    # A deadline that cuts the archives short leaves no lead behind: the lead cursor wraps.
    waiting = await service.decide(draft(message="m-lead-2"), "7")
    await service.decide(draft("other", "m-other-2"), "7")
    last = await service.decide(draft("other", "m-other-3"), "7")

    async def untouched(intake_id: UUID) -> IntakeRecord:
        order.append(intake_id)
        return await service.store.get(intake_id)  # as an attempt the provider refused

    clock = iter(range(10))
    monkeypatch.setattr("daimon.core.lead_intake_service.monotonic", lambda: next(clock))
    monkeypatch.setattr(service, "_resume", untouched)
    order.clear()
    cut = await service.resume_batch(reads, skip=(), deadline=1.5)
    assert order[0] == waiting.id and len(order) == 2 and last.id not in order
    assert not cut.has_more_pending and cut.has_more_archives


async def test_a_full_pool_still_tells_the_decide_step_to_try_again(
    lead_sessions: async_sessionmaker[AsyncSession], monkeypatch: pytest.MonkeyPatch
) -> None:
    """The failure record needs the same pool the decision could not get: when it fails
    too, the step still hears it may try again, rather than an unhandled error."""
    from sqlalchemy.exc import TimeoutError as PoolTimeoutError

    store, service, _ = await setup(lead_sessions, "active")

    async def full(*_a: object, **_k: object) -> object:
        raise PoolTimeoutError("pool exhausted")

    monkeypatch.setattr(service, "_accept", full)
    monkeypatch.setattr(store, "record_failure", full)
    with pytest.raises(SubmitRefused) as refused:
        await service.decide(draft(), "7")
    assert refused.value.passing, "try again, not a lasting refusal"


def _co_uk(message: str, who: str = "ada", ports: FakePorts | None = None) -> LeadDraft:
    """A lead whose verified sender has a company domain a research step may look up. Another
    sender (`who`) gets a mail of their own in `ports`: one sender's later mail joins a lead."""
    if ports is not None:
        ports.texts[message] = ports.source_text.replace("ada@", f"{who}@")
    return draft(message=message).model_copy(
        update={
            "enquirer_email": f"{who}@synthetic.co.uk",
            "company_domain": "synthetic.co.uk",
            "enquirer_evidence": f"From: Ada <{who}@synthetic.co.uk>",
            "company_evidence": "Ada, Synthetic synthetic.co.uk",
        }
    )


async def test_research_is_set_once_before_delivery_and_posted_inside_the_dossier(
    lead_sessions: async_sessionmaker[AsyncSession],
) -> None:
    store, service, ports = await setup(lead_sessions, "active")
    ports.source_text = (
        "From: Ada <ada@synthetic.co.uk>\nAda, Synthetic synthetic.co.uk\nA project."
    )
    ports.sender = ("Ada", "ada@synthetic.co.uk")

    @contextlib.asynccontextmanager
    async def reads() -> AsyncIterator[AuthorizeRead]:
        yield readable

    lead = await service.decide(_co_uk("m-research"), "7")
    late = await service.decide(_co_uk("m-late", "bo", ports), "7")
    personal = _co_uk("m-personal").model_copy(
        update={"enquirer_email": "ada@gmail.com", "enquirer_evidence": "From: Ada <ada@gmail.com>"}
    )
    ports.sender = ("Ada", "ada@gmail.com")
    ports.source_text = "From: Ada <ada@gmail.com>\nAda, Synthetic synthetic.co.uk\nA project."
    plain = await service.decide(personal, "7")
    assert lead.submission is not None and lead.submission.evidence.identity_verified
    assert set(await service.research_due(reads)) == {lead.id, late.id}
    assert (await store.get(plain.id)).research_state == "skipped", "a personal address"

    assert await service.research_subject(lead.id) == "synthetic.co.uk"
    assert await service.research_subject(lead.id) == "synthetic.co.uk", "a lost answer, again"
    assert await service.set_research(
        lead.id, ["Makes forecasting tools.", "<@1> https://x.example"]
    )
    assert not await service.set_research(lead.id, ["Again"]), "set once"
    assert await service.research_subject(lead.id) is None, "closed once set"
    await service.advance(lead.id)
    dossier = "\n".join(v for k, v in ports.contents.items() if k.startswith("dossier:"))
    assert RESEARCH_HEADING in dossier and "Makes forecasting tools." in dossier
    assert "<@1>" not in dossier and "https://" not in dossier

    # Delivered first (the routine's resume, say): research closes, nothing is stored.
    assert await service.research_subject(late.id) == "synthetic.co.uk"
    ports.contents.clear()
    await service.advance(late.id)
    assert not await service.set_research(late.id, ["Too late"])
    assert (await store.get(late.id)).research is None
    assert RESEARCH_HEADING not in "\n".join(ports.contents.values())
    assert await service.research_due(reads) == [], "nothing left to research"


async def test_erasure_takes_a_leads_research_and_research_never_outlives_it(
    lead_sessions: async_sessionmaker[AsyncSession],
) -> None:
    store, service, ports = await setup(lead_sessions, "active")
    ports.source_text = (
        "From: Ada <ada@synthetic.co.uk>\nAda, Synthetic synthetic.co.uk\nA project."
    )
    ports.sender = ("Ada", "ada@synthetic.co.uk")
    kept = await service.decide(_co_uk("m-kept"), "8")
    gone = await service.decide(_co_uk("m-gone", "bo", ports), "9")
    for record in (kept, gone):
        assert await service.research_subject(record.id) == "synthetic.co.uk"
    assert await service.set_research(kept.id, ["Makes forecasting tools."])
    for actor in ("8", "9"):  # the first set before its erasure, the second after
        async with lead_sessions() as session, session.begin():
            await erase_actor(session, store.tenant_id, actor)
    assert (await store.get(kept.id)).research is None, "set, then erased: gone"
    assert not await service.set_research(gone.id, ["After erasure"]), "erased, then set: refused"


async def test_research_and_delivery_take_turns_and_a_retry_renders_the_same_dossier(
    lead_sessions: async_sessionmaker[AsyncSession],
) -> None:
    """Research is set only under the claim delivery holds, and every post, retry and
    recovery of the dossier sees one text, even where research starts a new chunk."""
    store, service, ports = await setup(lead_sessions, "active")
    ports.source_text = (
        "From: Ada <ada@synthetic.co.uk>\nAda, Synthetic synthetic.co.uk\nA project."
    )
    ports.sender = ("Ada", "ada@synthetic.co.uk")
    # One line short of a full message, so the research block starts the next chunk.
    line = "A line of the enquiry, quoted in full."
    long = "\n".join([line] * ((DISCORD_MESSAGE_LIMIT - 30) // (len(line) + 1)))
    lead = await service.decide(_co_uk("m-chunks").model_copy(update={"thread_content": long}), "7")
    assert await service.research_subject(lead.id) == "synthetic.co.uk"
    async with store.claim(f"source:{lead.id}"):  # delivery holds the lead
        with pytest.raises(IntakeBusy):
            await service.set_research(lead.id, ["Makes forecasting tools."])
    assert await service.set_research(lead.id, ["Makes forecasting tools."])
    record = await store.get(lead.id)
    chunks = split_dossier(dossier_content(record))
    assert len(chunks) == 2 and RESEARCH_HEADING in chunks[1], "research starts a new chunk"

    ports.fail_step = "dossier:1"  # the second chunk is sent, its answer lost
    await service.advance(lead.id)
    ports.fail_step = None
    await service.advance(lead.id)
    tries = ports.prefixes["dossier:1"]
    assert len(tries) == 2 and tries[0] == tries[1] == json.dumps(chunks), "one text"
    assert ports.writes.count("dossier:1") == 1, "recovered, never sent twice"


async def test_research_due_reads_past_waiting_leads_and_skips_an_erased_one(
    lead_sessions: async_sessionmaker[AsyncSession], monkeypatch: pytest.MonkeyPatch
) -> None:
    """Leads a research step already took never hide newer ones, and a lead erased while
    the list is read is left out rather than failing the step."""
    from daimon.core import lead_intake_service

    store, service, ports = await setup(lead_sessions, "active")
    ports.source_text = (
        "From: Ada <ada@synthetic.co.uk>\nAda, Synthetic synthetic.co.uk\nA project."
    )
    ports.sender = ("Ada", "ada@synthetic.co.uk")

    @contextlib.asynccontextmanager
    async def reads() -> AsyncIterator[AuthorizeRead]:
        yield readable

    taken = await service.decide(_co_uk("m-taken"), "7")
    newer = await service.decide(_co_uk("m-newer", "bo", ports), "7")
    assert await service.research_subject(taken.id) == "synthetic.co.uk"
    monkeypatch.setattr(lead_intake_service, "RESEARCH_PAGE", 1)  # one lead a page
    assert await service.research_due(reads) == [taken.id, newer.id], "a taken lead, again"
    assert await service.set_research(taken.id, ["Makes forecasting tools."])
    assert await service.research_due(reads) == [newer.id], "past the lead already set"

    async def erased(_record: object) -> None:
        raise ValueError("intake_erased_or_expired")

    ports.sender = ("Ada", "ada@gmail.com")
    ports.source_text = "From: Ada <ada@gmail.com>\nAda, Synthetic synthetic.co.uk\nA project."
    personal = _co_uk("m-erased").model_copy(
        update={"enquirer_email": "ada@gmail.com", "enquirer_evidence": "From: Ada <ada@gmail.com>"}
    )
    await service.decide(personal, "7")
    monkeypatch.setattr(store, "save_research", erased)
    assert await service.research_due(reads) == [newer.id], "an erased lead is left out"


@pytest.mark.parametrize("result", ["fail", "complete", None])
async def test_mailbox_claim_admits_only_attempts_without_a_recorded_failure(
    db_session: AsyncSession, result: str | None
) -> None:
    from daimon.core.lead_intake_workflow import MailboxClaim
    from daimon.core.stores import workflow_runs
    from daimon.core.workflows import step_tools
    from daimon.testing.workflows import make_world

    world = await make_world(
        db_session,
        {"decide": {"kind": "agent", "instructions": "Decide."}},
        "decide",
    )
    run = await world.run()
    claimed = await world.claim(run.id, "decide")
    async with world.sm.begin() as session:
        attempt = await workflow_runs.running_attempt(session, claimed.step.id)
        assert attempt is not None
        grant = await step_tools.grant(
            session, attempt_id=attempt.id, account_id=world.owner, tenant_id=world.tenant_id
        )
        now = datetime.now(UTC)
        if result == "fail":
            await step_tools.fail(
                session, grant, reason="Closed step failed.", kind="missing_data", now=now
            )
        elif result == "complete":
            await step_tools.complete(
                session, grant, output=None, summary="", route=None, reason=None, now=now
            )
    claim = MailboxClaim(claimed.step, attempt.id)
    async with world.sm.begin() as session:
        if result == "fail":
            with pytest.raises(PermissionError, match="^workflow_not_authorized$"):
                await claim.check(session, lock=True)
        else:
            assert await claim.check(session, lock=True) is None
