"""Tenant-bound encrypted intake persistence and connection-owned recovery claims."""

from __future__ import annotations

import hashlib
import json
from collections.abc import AsyncIterator, Awaitable, Callable, Collection
from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta
from typing import Any, Final, Literal, NamedTuple
from uuid import UUID, uuid4

import structlog
from cryptography.fernet import MultiFernet
from daimon.core._models import (
    LeadIntakeConfig,
    LeadIntakeEffect,
    LeadIntakeExecution,
    LeadIntakeFailure,
    LeadIntakeRecord,
    LeadMailboxMessageRecord,
    LeadMailboxScanRecord,
    LeadMailboxState,
    LeadNamedHold,
    LeadOpportunityRecord,
    LeadResolutionAudit,
)
from daimon.core.access_policy import is_discord_snowflake
from daimon.core.github_credentials import decrypt_token, encrypt_token
from daimon.core.lead_intake import (
    CapturedRoute,
    IntakeBusy,
    IntakeConfig,
    IntakePolicy,
    IntakeRecord,
    LeadDestination,
    LeadEffectState,
    LeadProgress,
    LeadSource,
    LeadSourceKind,
    LeadSubmission,
    NamedHoldReceipt,
    captured_here,
    is_gmail_message_id,
    normalize_project,
)
from daimon.core.lead_intake_access import (
    LeadReadDenied,
    LeadReadTarget,
    actual_thread_id,
    joinable,
    read_target,
)
from daimon.core.lead_intake_execution import (
    WorkflowExecution,
    current_intake_execution,
    current_routine_start_private,
    lane_grant,
)
from daimon.core.stores.identity import find_platform_principal
from pydantic import BaseModel, Field
from sqlalchemy import ColumnElement, case, delete, func, literal, select, text, tuple_, update
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker


class MailboxState(BaseModel):
    checkpoint: datetime | None = None
    discovered: list[str] = Field(default_factory=list)
    error_code: str | None = None
    #: The record a workflow's apply step stopped after, so the next run goes on from it. A
    #: release that does not know it drops it on save: the next run then starts over.
    apply_after: UUID | None = None


class PolicyChanged(Exception):
    """The recipients changed before the decision could be stored."""


class SettledElsewhere(Exception):
    """The mail settled without an ordinary record."""

    def __init__(self, how: Literal["named", "other"]) -> None:
        super().__init__(how)
        self.how = how


class DecidedElsewhere(Exception):
    """The mail already had an ordinary record, which this call did not store."""

    def __init__(self, record: IntakeRecord) -> None:
        super().__init__("decided_elsewhere")
        self.record = record


class StepNotEnded(Exception):
    """The workflow step could not end with the decision, so the decision is not stored."""

    def __init__(self, said: str) -> None:
        super().__init__("step_not_ended")
        self.said = said


_FINAL_CAPTURE_REFUSALS: Final = frozenset({"mail_hold_undeliverable", "mail_already_settled"})


class IntakeStore:
    """One tenant per instance; all queries retain the tenant predicate."""

    def __init__(
        self,
        sessions: async_sessionmaker[AsyncSession],
        fernet: MultiFernet,
        tenant_id: UUID,
        *,
        before_decision: Callable[[AsyncSession], Awaitable[None]] | None = None,
        decision_refused: Callable[[AsyncSession, str], Awaitable[None]] | None = None,
        after_decision: Callable[[AsyncSession, IntakeRecord | NamedHoldReceipt], Awaitable[None]]
        | None = None,
    ) -> None:
        self.sessions, self.fernet, self.tenant_id = sessions, fernet, tenant_id
        # A workflow checks its claim in the transaction that settles the mail.
        self._before_decision = before_decision
        self._decision_refused = decision_refused
        # A workflow ends its step in the transaction that stores its own decision.
        self._after_decision = after_decision

    def seal(self, value: str) -> bytes:
        return encrypt_token(self.fernet, value)

    def open(self, value: bytes) -> str:
        return decrypt_token(self.fernet, value)

    async def configure(self, config: IntakeConfig, credentials: dict[str, str]) -> None:
        """Operator service entrypoint; credentials never enter tool arguments."""
        if not config.gmail_mailbox.strip():
            # Discoveries are keyed by the mailbox, not the connection's name.
            raise ValueError("gmail_mailbox_required")
        values = dict(
            tenant_id=self.tenant_id,
            config=config.model_dump(mode="json"),
            encrypted_credentials=self.seal(json.dumps(credentials)),
        )
        async with self.sessions() as session, session.begin():
            existing = await session.get(LeadIntakeConfig, self.tenant_id, with_for_update=True)
            # The sales channel is never a route's: a routed enquiry is never a sales lead.
            routed = set(
                await session.scalars(
                    select(LeadIntakeRecord.destination_channel_id).where(
                        LeadIntakeRecord.tenant_id == self.tenant_id,
                        LeadIntakeRecord.route.is_not(None),
                        LeadIntakeRecord.status.in_(("pending", "review")),
                        LeadIntakeRecord.expires_at > datetime.now(UTC),
                    )
                )
            )
            if existing is not None:
                policy = IntakePolicy.model_validate(existing.policy or {})
                routed |= {r.channel_id for r in policy.routes}
            if config.channel_id in routed:
                raise ValueError("sales_channel_is_a_route")
            if existing is not None:
                previous = IntakeConfig.model_validate(existing.config)
                excluded = {"mode", "revision"}
                changed = previous.model_dump(exclude=excluded) != config.model_dump(
                    exclude=excluded
                )
                if config.revision < previous.revision or (
                    changed and config.revision <= previous.revision
                ):
                    raise ValueError("configuration_revision_must_increase")
                if changed:
                    outstanding = await session.scalar(
                        select(LeadIntakeEffect.intake_id)
                        .join(
                            LeadIntakeRecord,
                            (LeadIntakeRecord.tenant_id == LeadIntakeEffect.tenant_id)
                            & (LeadIntakeRecord.id == LeadIntakeEffect.intake_id),
                        )
                        .where(
                            LeadIntakeRecord.tenant_id == self.tenant_id,
                            LeadIntakeRecord.status.in_(("pending", "review")),
                        )
                        .limit(1)
                    )
                    if outstanding is not None:
                        raise ValueError("finish_outstanding_effects_before_reconfiguration")
            await session.execute(
                insert(LeadIntakeConfig)
                .values(**values)
                .on_conflict_do_update(
                    index_elements=["tenant_id"],
                    set_={k: v for k, v in values.items() if k != "tenant_id"},
                )
            )

    async def policy(self) -> IntakePolicy:
        """Who is told and what stays in the inbox; the default when none was set."""
        async with self.sessions() as session:
            value = await session.scalar(
                select(LeadIntakeConfig.policy).where(LeadIntakeConfig.tenant_id == self.tenant_id)
            )
        return IntakePolicy.model_validate(value or {})

    async def set_policy(self, policy: IntakePolicy) -> None:
        await self.update_policy(lambda _current: policy)

    async def update_policy(self, change: Callable[[IntakePolicy], IntakePolicy]) -> IntakePolicy:
        """Read, merge and save operator choices under one row lock."""
        async with self.sessions.begin() as session:
            row = (
                await session.execute(
                    select(LeadIntakeConfig.config, LeadIntakeConfig.policy)
                    .where(LeadIntakeConfig.tenant_id == self.tenant_id)
                    .with_for_update()
                )
            ).one_or_none()
            if row is None:
                raise ValueError("intake_not_configured")
            policy = change(IntakePolicy.model_validate(row.policy or {}))
            config = IntakeConfig.model_validate(row.config)
            if any(route.channel_id == config.channel_id for route in policy.routes):
                raise ValueError("route_is_sales_channel")
            await session.execute(
                update(LeadIntakeConfig)
                .where(LeadIntakeConfig.tenant_id == self.tenant_id)
                .values(policy=policy.model_dump(mode="json"))
            )
            return policy

    async def _current(self, session: AsyncSession, config: IntakeConfig) -> IntakePolicy:
        """The policy, read under a share lock with the configuration it belongs to.

        A caller whose configuration is no longer the stored one is refused: who is told, and
        of which mailbox, come from one row read once, in the transaction that stores them."""
        row = (
            await session.execute(
                select(LeadIntakeConfig.config, LeadIntakeConfig.policy)
                .where(LeadIntakeConfig.tenant_id == self.tenant_id)
                .with_for_update(read=True)
            )
        ).one_or_none()
        if row is None or IntakeConfig.model_validate(row.config) != config:
            raise PolicyChanged()
        return IntakePolicy.model_validate(row.policy or {})

    async def _held_people(
        self, session: AsyncSession, config: IntakeConfig, kind: str
    ) -> tuple[str, ...]:
        """Keep the recipients stable until the decision commits."""
        return (await self._current(session, config)).held_user_ids.get(kind, ())

    async def configuration(self) -> tuple[IntakeConfig, dict[str, str]]:
        async with self.sessions() as session:
            row = await session.get(LeadIntakeConfig, self.tenant_id)
            if row is None:
                raise ValueError("intake_not_configured")
            return IntakeConfig.model_validate(row.config), json.loads(
                self.open(row.encrypted_credentials)
            )

    @asynccontextmanager
    async def claim(self, key: str) -> AsyncIterator[None]:
        # A dedicated transaction owns the lock while each intent/result commits
        # independently. Connection death releases it; successors reconcile intents.
        async with self.sessions() as session, session.begin():
            acquired = await session.scalar(
                text("SELECT pg_try_advisory_xact_lock(hashtextextended(:key, 0))"),
                {"key": f"lead:{self.tenant_id}:{key}"},
            )
            if not acquired:
                raise IntakeBusy("intake_busy")
            yield

    @asynccontextmanager
    async def serialize(self, key: str) -> AsyncIterator[None]:
        """Wait for, then hold, a lock on `key` until the block ends: a short critical section
        that must not run twice at once, such as finding a sender's lead and storing a mail."""
        async with self.sessions() as session, session.begin():
            await session.execute(
                text("SELECT pg_advisory_xact_lock(hashtextextended(:key, 0))"),
                {"key": f"lead-serial:{self.tenant_id}:{key}"},
            )
            yield

    async def earlier_lead(
        self,
        enquirer_email: str,
        config: IntakeConfig,
        *,
        exclude: UUID | None = None,
    ) -> IntakeRecord | None:
        """The earliest lead still held from `enquirer_email` in the sales channel that a later
        mail can join: not another team's, not itself a follow-up, and with a thread, or still
        pending under the current configuration (it will have one). Only payloads still held
        are read, so an erased or expired lead never matches; the payload is sealed, so each
        candidate is opened here."""
        wanted = enquirer_email.strip().casefold()
        if not wanted:
            return None
        async with self.sessions() as session:
            rows = (
                await session.execute(
                    select(LeadIntakeRecord)
                    .where(
                        LeadIntakeRecord.tenant_id == self.tenant_id,
                        LeadIntakeRecord.destination_channel_id == config.channel_id,
                        LeadIntakeRecord.route.is_(None),
                        LeadIntakeRecord.status.in_(("pending", "review", "completed")),
                        LeadIntakeRecord.encrypted_payload.is_not(None),
                        LeadIntakeRecord.expires_at > datetime.now(UTC),
                    )
                    .order_by(LeadIntakeRecord.created_at, LeadIntakeRecord.id)
                )
            ).scalars()
            ids = [
                record.id
                for record in map(self._record, rows)
                if record.id != exclude
                and record.submission is not None
                and record.submission.follow_up_of is None
                and (record.submission.evidence.enquirer_email or "").strip().casefold() == wanted
            ]
        for intake_id in ids:
            record = await self.get(intake_id)  # with its effects, for its thread
            if joinable(record, config):
                return record
        return None

    async def accept(
        self,
        config: IntakeConfig,
        submission: LeadSubmission,
        actor_id: str | None,
        provenance: tuple[UUID, UUID] | None = None,
        *,
        archive_due: bool = False,
        route: CapturedRoute | None = None,
        channel_id: str | None = None,
        thread_id: str | None = None,
        unnamed_kind: str | None = None,
        replay: bool = True,
    ) -> IntakeRecord:
        """Store one mail's decision once; a replay returns the first record.

        With `replay` off, a record another call stored raises `DecidedElsewhere` instead,
        once the mail's ledger row is settled to it.

        `thread_id` is the earlier lead's thread a follow-up (`follow_up_of`) is posted in,
        so its readers are that thread's from the start. A follow-up gets no research."""
        run = isinstance(provenance, WorkflowExecution)
        digest = self.digest_of(submission.source)
        now = datetime.now(UTC)
        raw = submission.evidence.raw_source
        evidence = submission.evidence.model_copy(update={"raw_source": None})
        submission = submission.model_copy(update={"evidence": evidence})
        record = IntakeRecord(
            id=uuid4(),
            tenant_id=self.tenant_id,
            source_digest=digest,
            # A mail kept for a person is `rejected` too: final for every release.
            status="rejected" if submission.classification == "other" else "pending",
            submission=submission,
            actor_id=actor_id,
            agent_id=config.agent_id,
            routine_id=provenance[0] if provenance and not run else None,
            workflow_id=config.workflow_id if run else None,
            workflow_run_id=provenance[0] if run else None,
            execution_id=provenance[1] if provenance else None,
            # A routed enquiry is never the sales channel's: revision 0 keeps the release
            # before this one from ever delivering it, whatever it does with the payload.
            config_revision=0 if route is not None else config.revision,
            created_at=now,
            destination=LeadDestination(
                guild_id=config.guild_id, channel_id=channel_id or config.channel_id
            ),
            expires_at=now + timedelta(days=config.retention_days),
            raw_expires_at=now + timedelta(days=config.raw_retention_days),
            progress=LeadProgress(discord_thread_id=thread_id),
            research_state="skipped" if submission.follow_up_of is not None else None,
        )
        async with self.sessions() as session, session.begin():
            if self._before_decision is not None:
                await self._before_decision(session)
            await self._lock_source(session, digest)
            settled = await self._settled(session, digest)
            if settled is not None:
                raise SettledElsewhere(settled)
            # A workflow's decision is stored only under the configuration that admitted it.
            policy = (
                await self._current(session, config) if run or unnamed_kind is not None else None
            )
            if (
                unnamed_kind is not None
                and policy is not None
                and policy.held_user_ids.get(unnamed_kind, ())
            ):
                raise PolicyChanged()
            await session.execute(
                insert(LeadIntakeRecord)
                .values(
                    tenant_id=self.tenant_id,
                    id=record.id,
                    source_digest=digest,
                    actor_digest=actor_digest(self.tenant_id, actor_id) if actor_id else None,
                    status=record.status,
                    encrypted_payload=self.seal(record.model_dump_json()),
                    encrypted_raw=self.seal(raw) if raw else None,
                    created_at=now,
                    expires_at=record.expires_at,
                    raw_expires_at=record.raw_expires_at,
                    destination_guild_id=config.guild_id,
                    destination_channel_id=channel_id or config.channel_id,
                    needs_person=submission.needs_person,
                    archive_due=archive_due,
                    # A routine fire's, for judging failed runs; a workflow lane's is not.
                    execution_id=provenance[1] if provenance and not run else None,
                    route=route.model_dump(mode="json") if route is not None else None,
                )
                .on_conflict_do_nothing(index_elements=["tenant_id", "source_digest"])
            )
            row = (
                await session.execute(
                    select(LeadIntakeRecord).where(
                        LeadIntakeRecord.tenant_id == self.tenant_id,
                        LeadIntakeRecord.source_digest == digest,
                    )
                )
            ).scalar_one_or_none()
            if row is None:
                # The database guard dropped the insert: the mail expired or settled during
                # the lock wait.
                raise SettledElsewhere(await self._settled(session, digest) or "other")
            await self._settle(session, digest, row.id, row.status)
            found = self._record(row)
            if self._after_decision is not None and found.id == record.id:
                await self._after_decision(session, found)
        if not replay and found.id != record.id:
            raise DecidedElsewhere(found)
        return found

    async def _settle(
        self, session: AsyncSession, digest: str, intake_id: UUID, status: str
    ) -> None:
        """Mark the mail's ledger row decided, so it is never listed as undecided again."""
        await session.execute(
            update(LeadMailboxMessageRecord)
            .where(
                LeadMailboxMessageRecord.tenant_id == self.tenant_id,
                LeadMailboxMessageRecord.source_digest == digest,
            )
            .values(intake_id=intake_id, disposition=status, encrypted_message_id=None)
        )

    def _record(self, row: LeadIntakeRecord) -> IntakeRecord:
        # Readers come from the capture-time columns, which survive erasure.
        destination = LeadDestination(
            guild_id=row.destination_guild_id, channel_id=row.destination_channel_id
        )
        if row.encrypted_payload is not None and row.expires_at > datetime.now(UTC):
            record = IntakeRecord.model_validate_json(self.open(row.encrypted_payload))
            return record.model_copy(
                update={
                    "destination": destination,
                    "archive_due": row.archive_due,
                    "route": CapturedRoute.model_validate(row.route) if row.route else None,
                }
            )
        return IntakeRecord(
            id=row.id,
            tenant_id=self.tenant_id,
            source_digest=row.source_digest,
            status="expired",
            submission=None,
            destination=destination,
            config_revision=0,
            created_at=row.created_at,
            expires_at=row.expires_at,
            raw_expires_at=row.raw_expires_at,
        )

    def digest_of(self, source: LeadSource) -> str:
        """The tenant-scoped digest a source's record and ledger row are keyed by."""
        connection = "gmail" if source.kind == "gmail" else "discord"
        return hashlib.sha256(f"{self.tenant_id}:{connection}:{source.key}".encode()).hexdigest()

    async def _lock_source(self, session: AsyncSession, digest: str) -> None:
        """Share the source lock with the database guard used by older submitters."""
        await session.execute(
            text("SELECT pg_advisory_xact_lock(hashtextextended(:source, 0))"),
            {"source": f"{self.tenant_id}:{digest}"},
        )

    async def existing(self, source: LeadSource) -> IntakeRecord | None:
        """The record already stored for `source`, if any; a replay returns it unchanged.

        It also settles the mail's ledger row, as `accept` does, for a row a scan wrote late.
        """
        digest = self.digest_of(source)
        async with self.sessions() as session, session.begin():
            row = (
                await session.execute(
                    select(LeadIntakeRecord.id, LeadIntakeRecord.status).where(
                        LeadIntakeRecord.tenant_id == self.tenant_id,
                        LeadIntakeRecord.source_digest == digest,
                    )
                )
            ).first()
            if row is None:
                return None
            if self._before_decision is not None:
                await self._before_decision(session)
            await self._settle(session, digest, row.id, row.status)
        return await self.get(row.id)

    async def capture_named_hold(
        self,
        config: IntakeConfig,
        source: LeadSource,
        kind: str,
        *,
        clock: Callable[[], datetime] | None = None,
    ) -> IntakeRecord | None:
        """Settle the ledger and save only a sealed link and fixed people in one transaction."""
        refused: str | None = None
        existing_id: UUID | None = None
        async with self.sessions() as session, session.begin():
            if self._before_decision is not None:
                await self._before_decision(session)
            try:
                existing_id = await self._capture(session, config, source, kind, clock)
            except ValueError as exc:
                if self._decision_refused is None or str(exc) not in _FINAL_CAPTURE_REFUSALS:
                    raise
                refused = str(exc)
                await self._decision_refused(session, refused)
        if refused is not None:
            raise ValueError(refused)
        return await self.get(existing_id) if existing_id is not None else None

    async def _capture(
        self,
        session: AsyncSession,
        config: IntakeConfig,
        source: LeadSource,
        kind: str,
        clock: Callable[[], datetime] | None,
    ) -> UUID | None:
        digest = self.digest_of(source)
        existing_id: UUID | None = None
        await self._lock_source(session, digest)
        people = await self._held_people(session, config, kind)
        if not people:
            raise PolicyChanged()
        ledger = (
            await session.execute(
                select(LeadMailboxMessageRecord)
                .where(
                    LeadMailboxMessageRecord.tenant_id == self.tenant_id,
                    LeadMailboxMessageRecord.source_digest == digest,
                )
                .with_for_update()
            )
        ).scalar_one_or_none()
        ordinary = (
            await session.execute(
                select(LeadIntakeRecord.id, LeadIntakeRecord.status).where(
                    LeadIntakeRecord.tenant_id == self.tenant_id,
                    LeadIntakeRecord.source_digest == digest,
                )
            )
        ).first()
        now = clock() if clock is not None else datetime.now(UTC)
        mailbox = source.mailbox
        message_id = source.message_id
        guild_id = config.guild_id
        hold_kind = kind
        recipient_ids = list(dict.fromkeys(people))
        if (
            source.kind != LeadSourceKind.GMAIL
            or not mailbox
            or mailbox != mailbox.strip()
            or mailbox.casefold() != config.gmail_mailbox.casefold()
            or not is_gmail_message_id(message_id)
            or not is_discord_snowflake(guild_id)
            or not hold_kind.strip()
            or hold_kind != hold_kind.strip()
            or not recipient_ids
            or any(not is_discord_snowflake(person) for person in recipient_ids)
        ):
            raise ValueError("mail_hold_undeliverable")
        if ordinary is not None:
            existing_id = ordinary.id
            if ledger is not None:
                await self._settle(session, digest, ordinary.id, ordinary.status)
        elif ledger is not None and ledger.intake_id is not None:
            existing_id = ledger.intake_id
        elif ledger is not None and (
            ledger.disposition != "discovered" or ledger.expires_at <= now
        ):
            exists = await session.scalar(
                select(LeadNamedHold.source_digest).where(
                    LeadNamedHold.tenant_id == self.tenant_id,
                    LeadNamedHold.source_digest == digest,
                )
            )
            if exists is None:
                raise ValueError("mail_already_settled")
        else:
            if ledger is None:
                retains_until = now + timedelta(days=config.retention_days)
                if retains_until <= now:
                    raise ValueError("mail_hold_undeliverable")
                await session.execute(
                    insert(LeadMailboxMessageRecord)
                    .values(
                        tenant_id=self.tenant_id,
                        source_digest=digest,
                        mailbox_key=self.mailbox_key(config),
                        encrypted_message_id=self.seal(message_id),
                        disposition="discovered",
                        discovered_at=now,
                        expires_at=retains_until,
                    )
                    .on_conflict_do_nothing(index_elements=["tenant_id", "source_digest"])
                )
                ledger = (
                    await session.execute(
                        select(LeadMailboxMessageRecord)
                        .where(
                            LeadMailboxMessageRecord.tenant_id == self.tenant_id,
                            LeadMailboxMessageRecord.source_digest == digest,
                        )
                        .with_for_update()
                    )
                ).scalar_one()
                now = clock() if clock is not None else datetime.now(UTC)
                if (
                    ledger.disposition != "discovered"
                    or ledger.intake_id is not None
                    or ledger.expires_at <= now
                ):
                    raise ValueError("mail_already_settled")
            retains_until = ledger.expires_at
            # Main's seen_source treats only an expired ledger row without a record
            # as seen. Use that ordinary tombstone so an older scanner cannot put
            # this unread message id in its scan result during a rolling deploy.
            session.add(
                LeadNamedHold(
                    tenant_id=self.tenant_id,
                    source_digest=digest,
                    encrypted_link=self.seal(
                        json.dumps({"mailbox": mailbox, "message_id": message_id})
                    ),
                    guild_id=guild_id,
                    kind=hold_kind,
                    recipient_ids=recipient_ids,
                    deliveries={},
                    created_at=now,
                    expires_at=retains_until,
                )
            )
            ledger.disposition = "expired"
            ledger.encrypted_message_id = None
            ledger.mailbox_key = ""
            ledger.expires_at = datetime(1970, 1, 1, tzinfo=UTC)
            if self._after_decision is not None:
                await self._after_decision(session, NamedHoldReceipt())
        return existing_id

    async def record_failure(
        self,
        source: LeadSource | None,
        reason: str,
        provenance: tuple[UUID, UUID] | None = None,
    ) -> None:
        """Keep a submit that stored nothing: its mail's digest, a reason code and the run."""
        run = isinstance(provenance, WorkflowExecution)
        async with self.sessions() as session, session.begin():
            session.add(
                LeadIntakeFailure(
                    tenant_id=self.tenant_id,
                    id=uuid4(),
                    at=datetime.now(UTC),
                    source_digest=self.digest_of(source) if source else None,
                    reason=reason[:200],
                    routine_id=provenance[0] if provenance and not run else None,
                    workflow_run_id=provenance[0] if provenance and run else None,
                    # A routine fire's, for judging failed runs; a workflow lane's is not.
                    execution_id=provenance[1] if provenance and not run else None,
                )
            )

    def mailbox_key(self, config: IntakeConfig) -> str:
        """Discovery state follows the mailbox, so renaming its connection strands nothing."""
        mailbox = config.gmail_mailbox.strip().lower()
        return hashlib.sha256(f"{self.tenant_id}:gmail:{mailbox}".encode()).hexdigest()

    def source_digest(self, config: IntakeConfig, message_id: str) -> str:
        key = f"gmail:{config.gmail_mailbox.strip().lower()}:{message_id}"
        return hashlib.sha256(f"{self.tenant_id}:gmail:{key}".encode()).hexdigest()

    async def seen_source(self, config: IntakeConfig, message_id: str) -> bool:
        digest = self.source_digest(config, message_id)
        async with self.sessions() as session:
            accepted = await session.scalar(
                select(LeadIntakeRecord.id).where(
                    LeadIntakeRecord.tenant_id == self.tenant_id,
                    LeadIntakeRecord.source_digest == digest,
                )
            )
            expired_discovery = await session.scalar(
                select(LeadMailboxMessageRecord.source_digest).where(
                    LeadMailboxMessageRecord.tenant_id == self.tenant_id,
                    LeadMailboxMessageRecord.source_digest == digest,
                    LeadMailboxMessageRecord.expires_at <= datetime.now(UTC),
                )
            )
            return accepted is not None or expired_discovery is not None

    async def settled_without_record(self, digest: str) -> Literal["named", "other"] | None:
        """Distinguish a named hold from another settled mail with no intake record."""
        async with self.sessions() as session:
            return await self._settled(session, digest)

    async def _settled(
        self, session: AsyncSession, digest: str
    ) -> Literal["named", "other"] | None:
        named = (
            select(LeadNamedHold.source_digest)
            .where(LeadNamedHold.tenant_id == self.tenant_id, LeadNamedHold.source_digest == digest)
            .exists()
        )
        row = (
            await session.execute(
                select(
                    LeadMailboxMessageRecord.disposition,
                    LeadMailboxMessageRecord.expires_at,
                    LeadMailboxMessageRecord.intake_id,
                    named.label("named"),
                ).where(
                    LeadMailboxMessageRecord.tenant_id == self.tenant_id,
                    LeadMailboxMessageRecord.source_digest == digest,
                )
            )
        ).one_or_none()
        if (
            row is None
            or row.intake_id is not None
            or (row.disposition == "discovered" and row.expires_at > datetime.now(UTC))
        ):
            return None
        return "named" if row.named else "other"

    async def named_receipt(self, digest: str) -> NamedHoldReceipt | None:
        """Find the content-free receipt by the mail's ledger digest."""
        async with self.sessions() as session:
            found = await session.scalar(
                select(LeadNamedHold.source_digest).where(
                    LeadNamedHold.tenant_id == self.tenant_id,
                    LeadNamedHold.source_digest == digest,
                )
            )
        return NamedHoldReceipt() if found is not None else None

    async def decided(self, digest: str) -> IntakeRecord | NamedHoldReceipt | None:
        """Find the decision on this mail, so another step can finish from it."""
        async with self.sessions() as session:
            intake_id = await session.scalar(
                select(LeadIntakeRecord.id).where(
                    LeadIntakeRecord.tenant_id == self.tenant_id,
                    LeadIntakeRecord.source_digest == digest,
                )
            )
        return (
            await self.get(intake_id) if intake_id is not None else await self.named_receipt(digest)
        )

    def _waits(self, config: IntakeConfig) -> tuple[ColumnElement[bool], ...]:
        """A ledger row of this mailbox whose mail still waits for a decision: discovered,
        its id still held, not expired. Each scan lists it again (`mailbox`)."""
        return (
            LeadMailboxMessageRecord.tenant_id == self.tenant_id,
            LeadMailboxMessageRecord.mailbox_key == self.mailbox_key(config),
            LeadMailboxMessageRecord.disposition == "discovered",
            LeadMailboxMessageRecord.encrypted_message_id.is_not(None),
            LeadMailboxMessageRecord.expires_at > datetime.now(UTC),
        )

    async def discovered_message(self, config: IntakeConfig, digest: str) -> str | None:
        """The mail id an unexpired discovery's ledger digest names, or None: how a workflow
        step, which only ever holds the digest, reaches its own mail."""
        async with self.sessions() as session:
            sealed = await session.scalar(
                select(LeadMailboxMessageRecord.encrypted_message_id).where(
                    LeadMailboxMessageRecord.source_digest == digest, *self._waits(config)
                )
            )
        return self.open(sealed) if sealed is not None else None

    async def waiting(self, config: IntakeConfig, digests: Collection[str]) -> set[str]:
        """Which of these ledger digests name mail that still waits for a decision."""
        if not digests:
            return set()
        async with self.sessions() as session:
            found = await session.scalars(
                select(LeadMailboxMessageRecord.source_digest).where(
                    LeadMailboxMessageRecord.source_digest.in_(list(digests)), *self._waits(config)
                )
            )
        return set(found)

    async def is_discovered(self, config: IntakeConfig, message_id: str) -> bool:
        async with self.sessions() as session:
            identity = await session.scalar(
                select(LeadMailboxMessageRecord.source_digest).where(
                    LeadMailboxMessageRecord.tenant_id == self.tenant_id,
                    LeadMailboxMessageRecord.source_digest
                    == self.source_digest(config, message_id),
                    LeadMailboxMessageRecord.disposition == "discovered",
                    LeadMailboxMessageRecord.encrypted_message_id.is_not(None),
                    LeadMailboxMessageRecord.expires_at > datetime.now(UTC),
                )
            )
            return identity is not None

    async def get(self, intake_id: UUID) -> IntakeRecord:
        async with self.sessions() as session:
            row = await session.get(LeadIntakeRecord, (self.tenant_id, intake_id))
            if row is None:
                raise ValueError("intake_not_found")
            record = self._record(row)
            effects = (
                await session.execute(
                    select(LeadIntakeEffect)
                    .where(
                        LeadIntakeEffect.tenant_id == self.tenant_id,
                        LeadIntakeEffect.intake_id == intake_id,
                    )
                    .order_by(LeadIntakeEffect.created_at)
                )
            ).scalars()
            record.effects = [_effect_state(e) for e in effects] if record.submission else []
        if (
            record.submission is not None
            and record.submission.follow_up_of is not None
            and actual_thread_id(record) is None
        ):
            # Until it has posted, a follow-up's readers are its earlier lead's: that lead's
            # thread, or the thread its uncertain creation may have made. Read, never saved.
            try:
                earlier = await self.get(record.submission.follow_up_of)
            except ValueError:
                return record
            config, _ = await self.configuration()
            if record.error_code == "earlier_thread_unreachable" or not joinable(earlier, config):
                return record  # it will join another lead or become one: its own readers
            record.effects = [
                *record.effects,
                *(e for e in earlier.effects if e.step in ("starter", "thread")),
            ]
        return record

    async def list(
        self,
        limit: int = 100,
        *,
        pending_only: bool = False,
        archive_due_only: bool = False,
        after_id: UUID | None = None,
        destination_channel_id: str | None = None,
        authorize_read: Callable[[LeadReadTarget], Awaitable[None]] | None = None,
        config_revision: int | None = None,
    ) -> list[IntakeRecord]:
        async with self.sessions() as session:
            query = select(LeadIntakeRecord).where(LeadIntakeRecord.tenant_id == self.tenant_id)
            if destination_channel_id is not None:
                # A prefilter only: every returned record is still authorized.
                # The sales channel's records, and every routed enquiry: each goes to the
                # channel it was captured for, whatever the routes are now.
                query = query.where(
                    (LeadIntakeRecord.destination_channel_id == destination_channel_id)
                    | LeadIntakeRecord.route.is_not(None)
                )
            if pending_only:
                query = query.where(
                    LeadIntakeRecord.status.in_(("pending", "review")),
                    LeadIntakeRecord.expires_at > datetime.now(UTC),
                )
            if archive_due_only:
                query = query.where(
                    LeadIntakeRecord.archive_due.is_(True),
                    LeadIntakeRecord.expires_at > datetime.now(UTC),
                )
            if after_id is not None:
                after = await self.get(after_id)
                query = query.where(
                    tuple_(LeadIntakeRecord.created_at, LeadIntakeRecord.id)
                    > tuple_(literal(after.created_at), literal(after.id))
                )
            # Stream the query and apply the live permission predicate before
            # counting the visible page. Hidden IDs never become client cursors.
            # Archive retries take the least recently tried first.
            order = (
                (LeadIntakeRecord.archive_tried_at.asc().nulls_first(),) if archive_due_only else ()
            )
            rows = await session.stream_scalars(
                query.order_by(
                    *order, LeadIntakeRecord.created_at, LeadIntakeRecord.id
                ).execution_options(yield_per=100)
            )
            records: list[IntakeRecord] = []
            try:
                async for row in rows:
                    record = await self.get(row.id)
                    if (
                        config_revision is not None
                        and record.route is None  # a routed enquiry keeps its own route
                        and record.config_revision != config_revision
                    ):
                        continue
                    if authorize_read is not None:
                        try:
                            await authorize_read(read_target(record))
                        except LeadReadDenied:
                            continue
                    records.append(record)
                    if len(records) >= min(limit, 100):
                        break
            finally:
                await rows.close()
            return records

    async def health(self) -> dict[str, object]:
        async with self.sessions() as session:
            status = case(
                (LeadIntakeRecord.expires_at <= datetime.now(UTC), "expired"),
                (
                    (LeadIntakeRecord.status == "rejected") & LeadIntakeRecord.needs_person,
                    "held",
                ),
                else_=LeadIntakeRecord.status,
            )
            counts = await session.execute(
                select(status, func.count())
                .where(LeadIntakeRecord.tenant_id == self.tenant_id)
                .group_by(status)
            )
            oldest = await session.scalar(
                select(func.min(LeadIntakeRecord.created_at)).where(
                    LeadIntakeRecord.tenant_id == self.tenant_id,
                    LeadIntakeRecord.status.in_(("pending", "review")),
                    LeadIntakeRecord.expires_at > datetime.now(UTC),
                )
            )
            last_scan = await session.scalar(
                select(func.max(LeadMailboxScanRecord.completed_at)).where(
                    LeadMailboxScanRecord.tenant_id == self.tenant_id,
                    LeadMailboxScanRecord.state == "completed",
                )
            )
            unclassified, oldest_undecided = (
                await session.execute(
                    select(func.count(), func.min(LeadMailboxMessageRecord.discovered_at)).where(
                        LeadMailboxMessageRecord.tenant_id == self.tenant_id,
                        LeadMailboxMessageRecord.disposition == "discovered",
                        LeadMailboxMessageRecord.expires_at > datetime.now(UTC),
                    )
                )
            ).one()
            day = datetime.now(UTC) - timedelta(days=1)
            failed = await session.scalar(
                select(func.count()).where(
                    LeadIntakeFailure.tenant_id == self.tenant_id, LeadIntakeFailure.at > day
                )
            )
            last_failure = (
                await session.execute(
                    select(LeadIntakeFailure.at, LeadIntakeFailure.reason)
                    .where(LeadIntakeFailure.tenant_id == self.tenant_id)
                    .order_by(LeadIntakeFailure.at.desc())
                    .limit(1)
                )
            ).first()
            archive_due = await session.scalar(
                select(func.count()).where(
                    LeadIntakeRecord.tenant_id == self.tenant_id,
                    LeadIntakeRecord.archive_due.is_(True),
                )
            )
            return {
                "status_counts": dict(counts.tuples().all()),
                "archive_due_count": archive_due,
                "oldest_pending_at": oldest,
                "last_successful_scan_at": last_scan,
                "unclassified_count": unclassified,
                "oldest_undecided_at": oldest_undecided,
                "failed_submits_last_day": failed,
                "last_failed_submit": (
                    {"at": last_failure.at, "reason": last_failure.reason} if last_failure else None
                ),
            }

    async def archive_tried(self, intake_id: UUID) -> None:
        """An archive was tried and is still due: retries take the others first."""
        async with self.sessions() as session, session.begin():
            await session.execute(
                update(LeadIntakeRecord)
                .where(
                    LeadIntakeRecord.tenant_id == self.tenant_id, LeadIntakeRecord.id == intake_id
                )
                .values(archive_tried_at=datetime.now(UTC))
            )

    async def archived(self, intake_id: UUID) -> None:
        """Nothing more is due for the non-lead's mail: archived, kept or gone."""
        async with self.sessions() as session, session.begin():
            await session.execute(
                update(LeadIntakeRecord)
                .where(
                    LeadIntakeRecord.tenant_id == self.tenant_id, LeadIntakeRecord.id == intake_id
                )
                .values(archive_due=False)
            )

    async def save(self, record: IntakeRecord) -> None:
        if record.tenant_id != self.tenant_id:
            raise ValueError("tenant_mismatch")
        async with self.sessions() as session, session.begin():
            await session.execute(
                update(LeadIntakeRecord)
                .where(
                    LeadIntakeRecord.tenant_id == self.tenant_id,
                    LeadIntakeRecord.id == record.id,
                    LeadIntakeRecord.encrypted_payload.is_not(None),
                )
                .values(status=record.status, encrypted_payload=self.seal(record.model_dump_json()))
            )

    async def save_research(self, record: IntakeRecord) -> None:
        """Save a record's research fields while it is live: under its row lock, refused once
        erased or expired, so research never outlives the record it belongs to."""
        async with self.sessions() as session, session.begin():
            await self._lock_live(session, record.id)
            await session.execute(
                update(LeadIntakeRecord)
                .where(
                    LeadIntakeRecord.tenant_id == self.tenant_id, LeadIntakeRecord.id == record.id
                )
                .values(encrypted_payload=self.seal(record.model_dump_json()))
            )

    async def adopt(self, intake_id: UUID, revision: int) -> None:
        """Rebind unfinished work to an operator-reviewed revision, audited.

        Connections, CRM and mappings may change; the sales channel may not:
        a lead keeps the readers of the channel it was captured for.
        """
        async with self.claim(f"source:{intake_id}"):
            config, _ = await self.configuration()
            record = await self.get(intake_id)
            if revision != config.revision or record.status not in {"pending", "review"}:
                raise ValueError("configuration_or_intake_not_eligible")
            if record.route is not None:
                # It keeps its captured route and needs no revision; adopting would end that.
                raise ValueError("routed_enquiry_not_adoptable")
            if not captured_here(record, config):
                raise ValueError("destination_change_not_adoptable")
            for step in ("starter", "company", "contact", "deal"):
                if await self.effect(intake_id, step) is not None:
                    raise ValueError("cannot_rebind_started_effects")
            before = str(record.config_revision)
            record.config_revision, record.error_code = revision, None
            await self.audit(record, "deployment-operator", before, config.model_dump_json())

    async def claimed_thread_posts(self, record: IntakeRecord) -> list[str]:
        """The thread posts other records' follow-ups made: recovery never takes one of them."""
        async with self.sessions() as session:
            claimed = await session.scalars(
                select(LeadIntakeEffect.remote_id).where(
                    LeadIntakeEffect.tenant_id == self.tenant_id,
                    LeadIntakeEffect.intake_id != record.id,
                    LeadIntakeEffect.step.startswith("follow_up:"),
                    LeadIntakeEffect.remote_id.is_not(None),
                )
            )
            return [value for value in claimed if value is not None]

    async def starter_recovery_facts(self, record: IntakeRecord) -> tuple[list[str], bool]:
        async with self.sessions() as session:
            claimed = list(
                await session.scalars(
                    select(LeadIntakeEffect.remote_id).where(
                        LeadIntakeEffect.tenant_id == self.tenant_id,
                        LeadIntakeEffect.intake_id != record.id,
                        LeadIntakeEffect.step == "starter",
                        LeadIntakeEffect.remote_id.is_not(None),
                    )
                )
            )
            peers = (
                await session.execute(
                    select(LeadIntakeRecord)
                    .join(
                        LeadIntakeEffect,
                        (LeadIntakeRecord.tenant_id == LeadIntakeEffect.tenant_id)
                        & (LeadIntakeRecord.id == LeadIntakeEffect.intake_id),
                    )
                    .where(
                        LeadIntakeRecord.tenant_id == self.tenant_id,
                        LeadIntakeRecord.id != record.id,
                        LeadIntakeEffect.step == "starter",
                        LeadIntakeEffect.state == "uncertain",
                    )
                )
            ).scalars()
            title = record.submission.thread_title.strip() if record.submission else ""
            uncertain_peer = False
            for row in peers:
                other = self._record(row)
                if other.submission and other.submission.thread_title.strip() == title:
                    uncertain_peer = True
                    break
            return [value for value in claimed if value is not None], uncertain_peer

    async def effect(self, intake_id: UUID, step: str) -> LeadEffectState | None:
        async with self.sessions() as session:
            row = await session.get(LeadIntakeEffect, (self.tenant_id, intake_id, step))
            return _effect_state(row) if row else None

    async def _lock_live(self, session: AsyncSession, intake_id: UUID) -> None:
        # Erasure takes the same parent-row lock before deleting child rows.
        # A stale resolver/effect snapshot cannot resurrect sensitive children.
        identity = await session.scalar(
            select(LeadIntakeRecord.id)
            .where(
                LeadIntakeRecord.tenant_id == self.tenant_id,
                LeadIntakeRecord.id == intake_id,
                LeadIntakeRecord.encrypted_payload.is_not(None),
                LeadIntakeRecord.expires_at > datetime.now(UTC),
            )
            .with_for_update()
        )
        if identity is None:
            raise ValueError("intake_erased_or_expired")

    async def intent(self, intake_id: UUID, step: str, stable_key: str) -> None:
        async with self.sessions() as session, session.begin():
            await self._lock_live(session, intake_id)
            await session.execute(
                insert(LeadIntakeEffect)
                .values(
                    tenant_id=self.tenant_id,
                    intake_id=intake_id,
                    step=step,
                    stable_key=stable_key,
                    state="uncertain",
                    created_at=datetime.now(UTC),
                )
                .on_conflict_do_nothing()
            )

    async def finish(self, intake_id: UUID, step: str, remote_id: str) -> None:
        async with self.sessions() as session, session.begin():
            await session.execute(
                update(LeadIntakeEffect)
                .where(
                    LeadIntakeEffect.tenant_id == self.tenant_id,
                    LeadIntakeEffect.intake_id == intake_id,
                    LeadIntakeEffect.step == step,
                )
                .values(state="completed", remote_id=remote_id)
            )

    async def audit(
        self,
        record: IntakeRecord,
        actor_id: str,
        before: str,
        after: str,
        *,
        effect_resolution: tuple[str, str | None] | None = None,
    ) -> None:
        if record.tenant_id != self.tenant_id:
            raise ValueError("tenant_mismatch")
        async with self.sessions() as session, session.begin():
            await self._lock_live(session, record.id)
            updated = await session.scalar(
                update(LeadIntakeRecord)
                .where(
                    LeadIntakeRecord.tenant_id == self.tenant_id,
                    LeadIntakeRecord.id == record.id,
                    LeadIntakeRecord.encrypted_payload.is_not(None),
                    LeadIntakeRecord.expires_at > datetime.now(UTC),
                )
                .values(status=record.status, encrypted_payload=self.seal(record.model_dump_json()))
                .returning(LeadIntakeRecord.id)
            )
            if updated is None:
                raise ValueError("intake_erased_or_expired")
            if effect_resolution is not None:
                step, remote_id = effect_resolution
                conditions = (
                    LeadIntakeEffect.tenant_id == self.tenant_id,
                    LeadIntakeEffect.intake_id == record.id,
                    LeadIntakeEffect.step == step,
                    LeadIntakeEffect.state == "uncertain",
                )
                if remote_id is None:
                    await session.execute(delete(LeadIntakeEffect).where(*conditions))
                else:
                    await session.execute(
                        update(LeadIntakeEffect)
                        .where(*conditions)
                        .values(state="completed", remote_id=remote_id)
                    )
            session.add(
                LeadResolutionAudit(
                    id=uuid4(),
                    tenant_id=self.tenant_id,
                    intake_id=record.id,
                    encrypted_resolution=self.seal(
                        json.dumps(dict(actor=actor_id, before=before, after=after))
                    ),
                    created_at=datetime.now(UTC),
                )
            )

    async def mailbox(self, config: IntakeConfig) -> MailboxState:
        key = self.mailbox_key(config)
        async with self.sessions() as session:
            row = await session.get(LeadMailboxState, (self.tenant_id, key))
            state = (
                MailboxState.model_validate_json(self.open(row.encrypted_state))
                if row
                else MailboxState()
            )
            # The per-message ledger owns pending IDs and their expiry. Coverage
            # state contains only the checkpoint/error, never a second ID copy.
            encrypted_ids = await session.scalars(
                select(LeadMailboxMessageRecord.encrypted_message_id)
                .where(*self._waits(config))
                .order_by(
                    LeadMailboxMessageRecord.expires_at, LeadMailboxMessageRecord.source_digest
                )
            )
            state.discovered = [self.open(value) for value in encrypted_ids if value is not None]
            return state

    async def apply_cursor(self, config: IntakeConfig) -> UUID | None:
        """Where a workflow's apply step goes on from: lead intake's own state, never one a
        person reads."""
        return (await self.mailbox(config)).apply_after

    async def save_apply_cursor(self, config: IntakeConfig, after: UUID | None) -> None:
        await self._write_mailbox(config, lambda now: now.model_copy(update={"apply_after": after}))

    async def save_mailbox(self, config: IntakeConfig, state: MailboxState) -> None:
        """Save the scan's coverage. The apply cursor stays as it is now: only
        `save_apply_cursor` moves it, so a scan and an apply step never undo each other."""
        await self._write_mailbox(
            config, lambda now: state.model_copy(update={"apply_after": now.apply_after})
        )

    async def _write_mailbox(
        self, config: IntakeConfig, change: Callable[[MailboxState], MailboxState]
    ) -> None:
        """Change the stored state under its row lock, from what is stored now."""
        key = self.mailbox_key(config)
        async with self.sessions() as session, session.begin():
            stored = await session.scalar(
                select(LeadMailboxState.encrypted_state)
                .where(
                    LeadMailboxState.tenant_id == self.tenant_id,
                    LeadMailboxState.mailbox_key == key,
                )
                .with_for_update()
            )
            now = MailboxState.model_validate_json(self.open(stored)) if stored else MailboxState()
            state = change(now).model_copy(update={"discovered": []})
            encrypted = self.seal(state.model_dump_json())
            await session.execute(
                insert(LeadMailboxState)
                .values(tenant_id=self.tenant_id, mailbox_key=key, encrypted_state=encrypted)
                .on_conflict_do_update(
                    index_elements=["tenant_id", "mailbox_key"],
                    set_={"encrypted_state": encrypted},
                )
            )

    async def opportunity(
        self, config: IntakeConfig, record: IntakeRecord, company_id: str, description: str
    ) -> str:
        normalized = normalize_project(description)
        choice = (
            f"selected:{record.progress.selected_deal_id}"
            if record.progress.selected_deal_id
            else str(record.id)
            if record.progress.separate_opportunity_confirmed
            else f"{company_id}:{normalized}"
        )
        key = hashlib.sha256(
            f"{self.tenant_id}:{config.crm_connection_id}:{config.portal_id}:{choice}".encode()
        ).hexdigest()
        async with self.sessions() as session, session.begin():
            await self._lock_live(session, record.id)
            await session.execute(
                insert(LeadOpportunityRecord)
                .values(
                    tenant_id=self.tenant_id,
                    identity_digest=key,
                    intake_id=record.id,
                    encrypted_mapping=self.seal(
                        json.dumps(
                            dict(company_id=company_id, description=description, deal_id=None)
                        )
                    ),
                    expires_at=record.expires_at,
                )
                .on_conflict_do_nothing()
            )
        return key

    async def finish_opportunity(
        self, key: str, company_id: str, description: str, deal_id: str
    ) -> None:
        async with self.sessions() as session, session.begin():
            await session.execute(
                update(LeadOpportunityRecord)
                .where(
                    LeadOpportunityRecord.tenant_id == self.tenant_id,
                    LeadOpportunityRecord.identity_digest == key,
                )
                .values(
                    encrypted_mapping=self.seal(
                        json.dumps(
                            dict(company_id=company_id, description=description, deal_id=deal_id)
                        )
                    )
                )
            )

    async def start_scan(
        self,
        config: IntakeConfig,
        start: datetime,
        end: datetime,
        execution_id: UUID | None = None,
    ) -> UUID:
        identity = uuid4()
        async with self.sessions() as session, session.begin():
            session.add(
                LeadMailboxScanRecord(
                    tenant_id=self.tenant_id,
                    id=identity,
                    mailbox_key=self.mailbox_key(config),
                    window_start=start,
                    window_end=end,
                    state="running",
                    discovered_count=0,
                    started_at=datetime.now(UTC),
                    execution_id=execution_id,
                )
            )
        return identity

    async def record_discovered(
        self, config: IntakeConfig, message_ids: list[str], scan_id: UUID
    ) -> None:
        async with self.sessions() as session, session.begin():
            for message in message_ids:
                await session.execute(
                    insert(LeadMailboxMessageRecord)
                    .values(
                        tenant_id=self.tenant_id,
                        source_digest=self.source_digest(config, message),
                        mailbox_key=self.mailbox_key(config),
                        encrypted_message_id=self.seal(message),
                        disposition="discovered",
                        discovered_at=datetime.now(UTC),
                        expires_at=datetime.now(UTC) + timedelta(days=config.retention_days),
                    )
                    # A row an older release wrote has no time: the first scan now dates it.
                    .on_conflict_do_update(
                        index_elements=["tenant_id", "source_digest"],
                        set_={
                            "discovered_at": func.coalesce(
                                LeadMailboxMessageRecord.discovered_at, datetime.now(UTC)
                            )
                        },
                    )
                )

            await session.execute(
                update(LeadMailboxScanRecord)
                .where(
                    LeadMailboxScanRecord.tenant_id == self.tenant_id,
                    LeadMailboxScanRecord.id == scan_id,
                )
                .values(discovered_count=LeadMailboxScanRecord.discovered_count + len(message_ids))
            )

    async def finish_scan(self, scan_id: UUID, count: int, error: str | None) -> None:
        async with self.sessions() as session, session.begin():
            await session.execute(
                update(LeadMailboxScanRecord)
                .where(
                    LeadMailboxScanRecord.tenant_id == self.tenant_id,
                    LeadMailboxScanRecord.id == scan_id,
                )
                .values(
                    state="failed" if error else "completed",
                    discovered_count=count,
                    completed_at=datetime.now(UTC),
                    error_code=error,
                )
            )

    async def purge(self, now: datetime) -> None:
        """Erase all lead content/effects/audit, keeping only the source tombstone."""
        async with self.sessions() as session, session.begin():
            await _purge(session, now, self.tenant_id)


def _effect_state(row: LeadIntakeEffect) -> LeadEffectState:
    return LeadEffectState(
        step=row.step,
        stable_key=row.stable_key,
        state=row.state,
        remote_id=row.remote_id,
        created_at=row.created_at,
    )


type RevisionReader = Callable[[AsyncSession], Awaitable[str]]
"""Reads a routine's revision in a transaction the caller gives."""


@asynccontextmanager
async def bind_routine_execution(
    sessions: async_sessionmaker[AsyncSession],
    tenant_id: UUID,
    routine_id: UUID,
    execution_id: UUID,
    *,
    lifetime_s: float,
    started_private: bool,
    revision: RevisionReader | None = None,
) -> AsyncIterator[None]:
    """Issue a known grant and bind it to the turn. Its caller owns retirement. `revision`
    reads the routine's revision in the transaction that writes the grant: one connection, and
    a read that fails fails the grant."""
    async with sessions() as session, session.begin():
        held = None if revision is None else await revision(session)
        session.add(
            LeadIntakeExecution(
                tenant_id=tenant_id,
                id=execution_id,
                routine_id=routine_id,
                expires_at=datetime.now(UTC) + timedelta(seconds=lifetime_s),
                routine_revision=held,
            )
        )
    token = current_intake_execution.set((routine_id, execution_id))
    private_token = current_routine_start_private.set(started_private)
    try:
        yield
    finally:
        current_routine_start_private.reset(private_token)
        current_intake_execution.reset(token)


async def retire_routine_execution(
    session: AsyncSession, tenant_id: UUID, routine_id: UUID, execution_id: UUID
) -> None:
    """Retire only this fire's grant in the caller's transaction."""
    await session.execute(
        delete(LeadIntakeExecution).where(
            LeadIntakeExecution.tenant_id == tenant_id,
            LeadIntakeExecution.routine_id == routine_id,
            LeadIntakeExecution.id == execution_id,
        )
    )


@asynccontextmanager
async def routine_execution(
    sessions: async_sessionmaker[AsyncSession],
    tenant_id: UUID,
    routine_id: UUID,
    *,
    lifetime_s: float,
    started_private: bool,
    revision: RevisionReader | None = None,
) -> AsyncIterator[None]:
    """A standalone routine grant. Dispatched fires retire it with their outcome."""
    identity = uuid4()
    completed = False
    try:
        async with bind_routine_execution(
            sessions,
            tenant_id,
            routine_id,
            identity,
            lifetime_s=lifetime_s,
            revision=revision,
            started_private=started_private,
        ):
            yield
        completed = True
    finally:
        try:
            async with sessions() as session, session.begin():
                await retire_routine_execution(session, tenant_id, routine_id, identity)
        except Exception as error:
            if completed:
                raise
            structlog.get_logger(__name__).warning(
                "scheduler.standalone_grant_cleanup_failed",
                tenant_id=str(tenant_id),
                routine_id=str(routine_id),
                error_class=type(error).__name__,
            )


@asynccontextmanager
async def workflow_execution(
    sessions: async_sessionmaker[AsyncSession],
    tenant_id: UUID,
    run_id: UUID,
    *,
    lane: str,
    lifetime_s: float,
) -> AsyncIterator[UUID]:
    """`routine_execution` for a workflow run's step in `lane`; yields the grant's id.

    One grant per lane (`lane_grant`), so a lane's session keeps one execution across its
    steps and names the step it runs now: each step extends it by `lifetime_s` and leaves
    it. Deleting the run (or its workflow) deletes it, and an expired one is purged.
    """
    identity = lane_grant(run_id, lane)
    expires = datetime.now(UTC) + timedelta(seconds=lifetime_s)
    async with sessions() as session, session.begin():
        await session.execute(
            insert(LeadIntakeExecution)
            .values(tenant_id=tenant_id, id=identity, expires_at=expires, workflow_run_id=run_id)
            .on_conflict_do_update(
                index_elements=[LeadIntakeExecution.tenant_id, LeadIntakeExecution.id],
                set_={"expires_at": func.greatest(LeadIntakeExecution.expires_at, expires)},
            )
        )
    token = current_intake_execution.set(WorkflowExecution(run_id, identity))
    try:
        yield identity
    finally:
        current_intake_execution.reset(token)


class RoutineExecutionRead(NamedTuple):
    expires_at: datetime
    revision: str | None
    tools_digest: str | None = None


async def read_routine_execution(
    session: AsyncSession, tenant_id: UUID, routine_id: UUID, execution_id: UUID
) -> RoutineExecutionRead | None:
    """Read the exact fire's expiry, revision and tool list in one statement."""
    row = (
        await session.execute(
            select(
                LeadIntakeExecution.expires_at,
                LeadIntakeExecution.routine_revision,
                LeadIntakeExecution.tools_digest,
            ).where(
                LeadIntakeExecution.tenant_id == tenant_id,
                LeadIntakeExecution.routine_id == routine_id,
                LeadIntakeExecution.id == execution_id,
            )
        )
    ).one_or_none()
    return RoutineExecutionRead(*row) if row is not None else None


async def record_tools_digest(
    session: AsyncSession, tenant_id: UUID, routine_id: UUID, execution_id: UUID, digest: str
) -> bool:
    """Note the tool list this fire's session took; False when the fire's grant is gone."""
    noted = await session.execute(
        update(LeadIntakeExecution)
        .where(
            LeadIntakeExecution.tenant_id == tenant_id,
            LeadIntakeExecution.routine_id == routine_id,
            LeadIntakeExecution.id == execution_id,
        )
        .values(tools_digest=digest)
        .returning(LeadIntakeExecution.id)
    )
    return noted.scalar_one_or_none() is not None


async def execution_is_active(
    session: AsyncSession, tenant_id: UUID, routine_id: UUID, execution_id: UUID
) -> bool:
    row = await session.get(LeadIntakeExecution, (tenant_id, execution_id))
    return row is not None and row.routine_id == routine_id and row.expires_at > datetime.now(UTC)


async def fire_revision(
    session: AsyncSession, tenant_id: UUID, routine_id: UUID, execution_id: UUID
) -> str | None:
    """The routine revision a live fire of `routine_id` started under; None when the grant
    is gone, expired, another's, or recorded none."""
    row = await session.get(LeadIntakeExecution, (tenant_id, execution_id))
    if row is None or row.routine_id != routine_id or row.expires_at <= datetime.now(UTC):
        return None
    return row.routine_revision


async def workflow_execution_is_active(
    session: AsyncSession, tenant_id: UUID, run_id: UUID, execution_id: UUID
) -> bool:
    row = await session.get(LeadIntakeExecution, (tenant_id, execution_id))
    return row is not None and row.workflow_run_id == run_id and row.expires_at > datetime.now(UTC)


async def workflow_execution_expiry(
    session: AsyncSession, tenant_id: UUID, run_id: UUID, execution_id: UUID
) -> datetime | None:
    """When this run's lane grant ends; None when it is gone or another run's."""
    return await session.scalar(
        select(LeadIntakeExecution.expires_at).where(
            LeadIntakeExecution.tenant_id == tenant_id,
            LeadIntakeExecution.workflow_run_id == run_id,
            LeadIntakeExecution.id == execution_id,
        )
    )


async def purge_expired(session: AsyncSession, now: datetime) -> None:
    """Scheduler maintenance uses only ciphertext expiry; no decryption key needed."""
    await _purge(session, now, None)


# An intake's child rows, deleted in this order by retention and erasure.
_INTAKE_CHILDREN = (
    LeadIntakeEffect,
    LeadResolutionAudit,
    LeadOpportunityRecord,
    LeadMailboxMessageRecord,
)


async def _delete_children(
    session: AsyncSession, tenant_id: UUID | None, ids: list[UUID] | list[tuple[UUID, UUID]]
) -> None:
    """Delete the child rows of `ids`: intake ids in `tenant_id`, or (tenant, id) pairs."""
    for model in _INTAKE_CHILDREN:
        if tenant_id is None:
            await session.execute(
                delete(model).where(tuple_(model.tenant_id, model.intake_id).in_(ids))
            )
        else:
            await session.execute(
                delete(model).where(model.tenant_id == tenant_id, model.intake_id.in_(ids))
            )


async def _purge(session: AsyncSession, now: datetime, tenant_id: UUID | None) -> None:
    """Expire lead content in one tenant, or in every tenant when `tenant_id` is None."""
    await purge_auxiliary(session, now, tenant_id)
    named_scope = () if tenant_id is None else (LeadNamedHold.tenant_id == tenant_id,)
    await session.execute(
        delete(LeadNamedHold).where(*named_scope, LeadNamedHold.expires_at <= now)
    )
    expired: list[UUID] | list[tuple[UUID, UUID]]
    if tenant_id is None:
        expired = list(
            (
                await session.execute(
                    select(LeadIntakeRecord.tenant_id, LeadIntakeRecord.id)
                    .where(LeadIntakeRecord.expires_at <= now)
                    .with_for_update()
                )
            ).tuples()
        )
    else:
        expired = list(
            await session.scalars(
                select(LeadIntakeRecord.id)
                .where(
                    LeadIntakeRecord.tenant_id == tenant_id,
                    LeadIntakeRecord.expires_at <= now,
                )
                .with_for_update()
            )
        )
    await _delete_children(session, tenant_id, expired)
    in_tenant = () if tenant_id is None else (LeadIntakeRecord.tenant_id == tenant_id,)
    await session.execute(
        update(LeadIntakeRecord)
        .where(*in_tenant, LeadIntakeRecord.raw_expires_at <= now)
        .values(encrypted_raw=None)
    )
    await session.execute(
        update(LeadIntakeRecord)
        .where(*in_tenant, LeadIntakeRecord.expires_at <= now)
        .values(
            encrypted_payload=None,
            encrypted_raw=None,
            status="expired",
            actor_digest=None,
            archive_due=False,
        )
    )


def actor_digest(tenant_id: UUID, actor_id: str) -> str:
    return hashlib.sha256(f"{tenant_id}:{actor_id}".encode()).hexdigest()


async def erase_actor(session: AsyncSession, tenant_id: UUID, actor_id: str) -> int:
    """Privacy erasure removes actor-submitted evidence and its effects/audit."""
    ids = select(LeadIntakeRecord.id).where(
        LeadIntakeRecord.tenant_id == tenant_id,
        LeadIntakeRecord.actor_digest == actor_digest(tenant_id, actor_id),
        LeadIntakeRecord.encrypted_payload.is_not(None),
    )
    identities = list(await session.scalars(ids.with_for_update()))
    await _delete_children(session, tenant_id, identities)
    await session.execute(
        update(LeadIntakeRecord)
        .where(LeadIntakeRecord.tenant_id == tenant_id, LeadIntakeRecord.id.in_(identities))
        .values(
            encrypted_payload=None,
            encrypted_raw=None,
            actor_digest=None,
            status="expired",
            archive_due=False,
        )
    )
    return len(identities)


async def count_named_holds_for_user(session: AsyncSession, tenant_id: UUID, user_id: str) -> int:
    return int(
        await session.scalar(
            select(func.count()).where(
                LeadNamedHold.tenant_id == tenant_id,
                LeadNamedHold.recipient_ids.contains([user_id]),
            )
        )
        or 0
    )


async def erase_named_holds_for_user(session: AsyncSession, tenant_id: UUID, user_id: str) -> int:
    """Forget one recipient; keep the hold until its last recipient leaves."""
    rows = list(
        await session.scalars(
            select(LeadNamedHold)
            .where(
                LeadNamedHold.tenant_id == tenant_id,
                LeadNamedHold.recipient_ids.contains([user_id]),
            )
            .with_for_update()
        )
    )
    for row in rows:
        remaining = [person for person in row.recipient_ids if person != user_id]
        if not remaining:
            await session.delete(row)
        else:
            row.recipient_ids = remaining
            row.deliveries = {k: v for k, v in row.deliveries.items() if k != user_id}
    return len(rows)


async def count_actor(session: AsyncSession, tenant_id: UUID, actor_id: str) -> int:
    return int(
        await session.scalar(
            select(func.count())
            .select_from(LeadIntakeRecord)
            .where(
                LeadIntakeRecord.tenant_id == tenant_id,
                LeadIntakeRecord.actor_digest == actor_digest(tenant_id, actor_id),
                LeadIntakeRecord.encrypted_payload.is_not(None),
            )
        )
        or 0
    )


async def _configs(session: AsyncSession, tenant_ids: set[UUID]) -> list[tuple[UUID, IntakeConfig]]:
    rows = await session.execute(
        select(LeadIntakeConfig.tenant_id, LeadIntakeConfig.config).where(
            LeadIntakeConfig.tenant_id.in_(tenant_ids)
        )
    )
    return [(tenant, IntakeConfig.model_validate(payload)) for tenant, payload in rows]


async def notice_accounts(
    session: AsyncSession, tenant_id: UUID, workflow_id: UUID, *, platform: str
) -> list[UUID]:
    """The accounts of the people lead intake's policy names, when lead intake is bound to
    this workflow: they, not its owner or home channel, hear of its failing runs. Empty
    when it is not bound or none of them has an account here."""
    row = (
        await session.execute(
            select(LeadIntakeConfig.config, LeadIntakeConfig.policy)
            .where(LeadIntakeConfig.tenant_id == tenant_id)
            # Shared with the card's queueing: a concurrent bind waits for it, not between.
            .with_for_update(read=True)
        )
    ).first()
    if row is None or not row.config or row.config.get("workflow_id") != str(workflow_id):
        return []
    found: list[UUID] = []
    for user in IntakePolicy.model_validate(row.policy or {}).owner_user_ids:
        principal = await find_platform_principal(
            session, tenant_id=tenant_id, platform=platform, external_id=user
        )
        if principal is not None and principal.account_id not in found:
            found.append(principal.account_id)
    return found


async def bound_config(
    session: AsyncSession, tenant_id: UUID, *, key: str, holder: UUID
) -> dict[str, Any] | None:
    """The tenant's intake config, locked, when its `key` (`routine_id` or `workflow_id`) is
    `holder`; else None."""
    config = await session.scalar(
        select(LeadIntakeConfig.config)
        .where(LeadIntakeConfig.tenant_id == tenant_id)
        .with_for_update()
    )
    return dict(config) if config and config.get(key) == str(holder) else None


async def configured_routines(
    session: AsyncSession, tenant_ids: set[UUID]
) -> set[tuple[UUID, UUID]]:
    return {
        (tenant, config.routine_id)
        for tenant, config in await _configs(session, tenant_ids)
        if config.routine_id is not None
    }


async def configured_workflows(
    session: AsyncSession, tenant_ids: set[UUID]
) -> set[tuple[UUID, UUID]]:
    """The (tenant, workflow) pairs lead intake is bound to."""
    return {
        (tenant, config.workflow_id)
        for tenant, config in await _configs(session, tenant_ids)
        if config.workflow_id is not None
    }


async def purge_auxiliary(
    session: AsyncSession, now: datetime, tenant_id: UUID | None = None
) -> None:
    # Unclassified sources retain only a digest disposition after their TTL,
    # preventing overlapping scans from rediscovering the same stale source.
    expire_messages = (
        update(LeadMailboxMessageRecord)
        .where(LeadMailboxMessageRecord.expires_at <= now)
        .values(
            encrypted_message_id=None,
            disposition="expired",
            mailbox_key="",
        )
    )
    if tenant_id is not None:
        expire_messages = expire_messages.where(LeadMailboxMessageRecord.tenant_id == tenant_id)
    await session.execute(expire_messages)
    query = delete(LeadOpportunityRecord).where(LeadOpportunityRecord.expires_at <= now)
    if tenant_id is not None:
        query = query.where(LeadOpportunityRecord.tenant_id == tenant_id)
    await session.execute(query)
    query = delete(LeadMailboxScanRecord).where(
        LeadMailboxScanRecord.started_at <= now - timedelta(days=90)
    )
    if tenant_id is not None:
        query = query.where(LeadMailboxScanRecord.tenant_id == tenant_id)
    await session.execute(query)
    query = delete(LeadIntakeFailure).where(LeadIntakeFailure.at <= now - timedelta(days=90))
    if tenant_id is not None:
        query = query.where(LeadIntakeFailure.tenant_id == tenant_id)
    await session.execute(query)


async def confirmation_tools(
    sessions: async_sessionmaker[AsyncSession], tenant_id: UUID
) -> frozenset[str]:
    """Only opted-in tenants add the resolver to their mandatory approval gates."""
    async with sessions() as session:
        configured = await session.scalar(
            select(LeadIntakeConfig.tenant_id).where(LeadIntakeConfig.tenant_id == tenant_id)
        )
    return frozenset({"lead_intake_resolve"}) if configured else frozenset()
