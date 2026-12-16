"""Judging is paid from the workspace's credits, under the person who starts it."""

from __future__ import annotations

from collections.abc import AsyncIterator
from decimal import Decimal
from pathlib import Path

import pytest
from daimon.core.evals.access import Share, Subject
from daimon.core.evals.bundle import DirSource, to_zip
from daimon.core.evals.format import ModelChoice
from daimon.core.evals.scoring.judges import Completion
from daimon.core.evals.scoring.service import JudgeRequest, ScoringService
from daimon.core.evals.service import EvalRefused, EvalService
from daimon.core.stores import tenant_ledger, usage_events
from daimon.testing.factories import make_ledger_entry, make_tenant
from daimon.testing.settings_mock import bare_settings
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

_SOURCE = DirSource(Path(__file__).parent / "example_bundle")
_JUDGE = ModelChoice(backend="anthropic", model="claude-haiku-4-5")


class _Client:
    async def complete(
        self, model: ModelChoice, system: str, prompt: str, max_tokens: int, *, tenant_id: str
    ) -> Completion:
        return Completion('{"critique": "ok", "verdict": "yes"}', 1000, 50)


async def _chunks(data: bytes) -> AsyncIterator[bytes]:
    yield data


async def _setup(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    *,
    credits: str,
    markup: str = "1.0",
) -> tuple[ScoringService, Subject, Subject, str]:
    """The example run in a workspace holding `credits` USD; an admin, a member and the run's
    id."""
    settings = bare_settings()
    settings = settings.model_copy(
        update={"billing": settings.billing.model_copy(update={"markup": Decimal(markup)})}
    )
    tenant = await make_tenant(db_session, platform="web", workspace_id="team-a")
    await make_ledger_entry(db_session, tenant=tenant, delta_usd=Decimal(credits))
    await db_session.commit()
    admin = Subject(tenant_id=tenant.id, platform="web", key="web:alex", role="admin")
    member = Subject(tenant_id=tenant.id, platform="web", key="web:rae", role="member")
    evals = EvalService(db_session_factory, settings)
    bundle = to_zip({n: _SOURCE.read(n) for n in _SOURCE.names()})
    [run_id] = (await evals.import_bundle(admin, _chunks(bundle))).runs
    scoring = ScoringService(db_session_factory, settings, evals, client=_Client())
    return scoring, admin, member, run_id


async def test_judge_when_a_member_starts_it_then_the_workspace_pays_under_them(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    scoring, admin, member, run_id = await _setup(
        db_session, db_session_factory, credits="10", markup="2"
    )
    evals = scoring._evals  # pyright: ignore[reportPrivateUsage]
    await evals.share(admin, "support-basics", [Share(kind="person", id=member.key, role="editor")])
    big = JudgeRequest(models=[_JUDGE], approve_cap_usd=1000)
    out = await scoring.judge(member, run_id, big)
    assert out.ran and out.scores > 0, "a member's large ceiling starts without an admin"
    rows = await usage_events.list_for_tenant(db_session, tenant_id=member.tenant_id)
    assert {r.platform_user_id for r in rows} == {member.key}, "the starter is the payer"
    balance = await tenant_ledger.get_balance(db_session, tenant_id=member.tenant_id)
    assert out.spent_usd > 0, "judging spent something"
    debited = float(Decimal("10") - balance)
    assert abs(debited - out.spent_usd) <= 1e-3 * out.spent_usd, (
        f"the workspace is debited what judging reports, at markup 2: {debited} vs {out.spent_usd}"
    )


async def test_judge_when_the_balance_is_depleted_then_it_is_refused(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    scoring, admin, _, run_id = await _setup(db_session, db_session_factory, credits="0")
    ask = JudgeRequest(models=[_JUDGE], approve_cap_usd=1)
    with pytest.raises(EvalRefused, match="paused"):
        await scoring.judge(admin, run_id, ask)
    estimate = await scoring.judge(admin, run_id, JudgeRequest(models=[_JUDGE]))
    assert not estimate.ran, "an estimate needs no credits"
