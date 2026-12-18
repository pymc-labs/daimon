"""Approval store fixtures shared by the transition and lifecycle cases."""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass, replace
from datetime import UTC, datetime, timedelta
from uuid import UUID, uuid4

import pytest
from daimon.core._models import WriteProof
from daimon.core.defaults.owned import owned_scope
from daimon.core.door_approval import Decision, run_id
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.stores import write_proofs as proofs
from daimon.core.stores.domain import ProofEvidence, WriteProofRow
from daimon.core.stores.mux_state import Clock, fixed_clock
from daimon.core.stores.selfhosted_resources import SelfHostedAgents
from daimon.testing.factories import make_platform_principal
from mux.contracts.ids import ModelRef
from mux.contracts.resources import AgentSpec
from mux.profiles.selfhosted import LOOP
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker

from .factories.write_proofs import proof_evidence

NOW = datetime(2026, 1, 15, tzinfo=UTC)
ARGS = {"person": {"name": "item-a", "n": 1}}
LIVE = proofs.Live(NOW + timedelta(minutes=3), NOW + timedelta(minutes=3))


def at(seconds: int) -> datetime:
    return NOW + timedelta(seconds=seconds)


async def compare(
    _session: AsyncSession,
    _tenant: UUID,
    _incoming: proofs.Subject,
    records: Mapping[UUID, proofs.Subject],
) -> proofs.LockedAuthority:
    return proofs.LockedAuthority(LIVE, dict.fromkeys(records, LIVE))


def only(
    execution: proofs.Authority, records: Mapping[UUID, proofs.Authority]
) -> proofs.CompareAuthority:
    async def compare_records(
        _session: AsyncSession,
        _tenant: UUID,
        _subject: proofs.Subject,
        incoming: Mapping[UUID, proofs.Subject],
    ) -> proofs.LockedAuthority:
        return proofs.LockedAuthority(
            execution, {proof: records[proof] for proof in incoming if proof in records}
        )

    return compare_records


@dataclass(frozen=True)
class Case:
    factory: async_sessionmaker[AsyncSession]
    tenant: UUID
    run: UUID
    subject: proofs.Subject

    def issue(
        self, name: str = "first", *, seconds: int = 20, policy: Decision = Decision.ASK
    ) -> proofs.Issue:
        return proofs.Issue(
            self.subject, name, policy, timedelta(seconds=seconds), ARGS, compare=compare
        )

    def claim(self, arguments: object = ARGS) -> proofs.Claim:
        return proofs.Claim(self.subject, arguments, compare=compare)

    def another_run(self) -> Case:
        evidence = self.subject.evidence
        source = evidence.source.model_copy(update={"message_id": "next-message"})
        execution = evidence.execution.model_copy(update={"origin_id": str(uuid4())})
        subject = replace(
            self.subject,
            evidence=evidence.model_copy(update={"source": source, "execution": execution}),
        )
        return replace(
            self,
            subject=subject,
            run=run_id(
                self.tenant,
                source.guild_id,
                source.parent_channel_id,
                source.thread_id,
                source.message_id,
            ),
        )

    async def apply(
        self,
        session: AsyncSession,
        incoming: proofs.Event,
        *,
        seconds: int = 0,
        clock: Clock | None = None,
    ) -> proofs.Result:
        return await proofs.apply(
            session,
            tenant=self.tenant,
            run=self.run,
            event=incoming,
            clock=clock if clock is not None else fixed_clock(at(seconds)),
        )

    async def commit(
        self, incoming: proofs.Event, *, seconds: int = 0, clock: Clock | None = None
    ) -> proofs.Result:
        while True:
            try:
                async with self.factory.begin() as session:
                    return await self.apply(session, incoming, seconds=seconds, clock=clock)
            except proofs.Rediscover:
                continue

    async def issue_row(
        self, name: str = "first", *, seconds: int = 20, created: int = 0
    ) -> WriteProofRow:
        result = await self.commit(self.issue(name, seconds=seconds), seconds=created)
        assert result.outcome is proofs.Outcome.ISSUED
        assert result.row is not None
        return result.row

    async def post(self, row: WriteProofRow, *, seconds: int = 1) -> None:
        result = await self.commit(
            proofs.Post(row.id, 0, f"card-{row.id}", True, compare=compare), seconds=seconds
        )
        assert result.outcome is proofs.Outcome.POSTED

    async def answered(
        self,
        name: str = "first",
        *,
        answer: proofs.Answer = proofs.Answer.APPROVE,
        timeout: int = 20,
        created: int = 0,
    ) -> WriteProofRow:
        row = await self.issue_row(name, seconds=timeout, created=created)
        await self.post(row, seconds=created + 1)
        result = await self.commit(press(row, answer), seconds=created + 2)
        assert result.outcome is proofs.Outcome.ANSWERED
        assert result.row is not None
        return result.row

    async def claimed(self, *, seconds: int = 3) -> WriteProofRow:
        result = await self.commit(self.claim(), seconds=seconds)
        assert result.outcome is proofs.Outcome.CLAIMED
        assert result.row is not None
        return result.row

    async def rows(self) -> dict[UUID, WriteProofRow]:
        async with self.factory() as session:
            return {
                row.id: WriteProofRow.model_validate(row)
                for row in await session.scalars(
                    select(WriteProof).where(WriteProof.run_id == self.run)
                )
            }


@pytest.fixture
async def case(db_committing_engine: AsyncEngine, db_clean: None) -> Case:
    factory = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    async with factory.begin() as session:
        principal = await make_platform_principal(
            session, platform="discord", external_id="requester"
        )
    tenant = principal.tenant_id
    spec = AgentSpec(name="example", model=ModelRef(provider=LOOP.provider, id="example-model"))
    agent = await SelfHostedAgents(factory).create(owned_scope(tenant, None), spec, key="seed")
    agent_id = derive_agent_uuid(tenant_id=tenant, ma_agent_id=agent.ref.id)
    evidence = ProofEvidence.model_validate(proof_evidence(principal.id))
    subject = proofs.Subject(
        principal.account_id, principal.external_id, agent_id, "sample", "change", evidence
    )
    return Case(
        factory,
        principal.tenant_id,
        run_id(principal.tenant_id, "workspace", "room", "thread", "message"),
        subject,
    )


def press(row: WriteProofRow, answer: proofs.Answer = proofs.Answer.APPROVE) -> proofs.Press:
    return proofs.Press(
        row.id, "requester", "workspace", "thread", f"card-{row.id}", True, answer, compare=compare
    )


def settlement(
    row: WriteProofRow, resolution: proofs.Success | proofs.WriteResolution
) -> proofs.Settlement:
    assert row.claimed_at is not None
    return proofs.Settlement(
        row.id, row.claimed_at, row.evidence.execution.attempt_digest, resolution
    )
