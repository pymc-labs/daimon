"""Starting runs: estimate, start with a cap, cancel, list. Workers run the items
(`daimon.core.evals.runner`); spend is kept on the run (`spend.add_spend`) and billed to the
run's workspace under the person who started it (`billing`)."""

from __future__ import annotations

import hashlib
from collections.abc import Callable, Collection, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from importlib.metadata import PackageNotFoundError, version
from typing import Final

from daimon.core.config import Settings
from daimon.core.evals import billing
from daimon.core.evals.access import Subject
from daimon.core.evals.blind import new_run_id
from daimon.core.evals.cost import estimate_run, priced
from daimon.core.evals.eval_tenant import eval_tenant
from daimon.core.evals.format import (
    Approval,
    Arm,
    Case,
    Estimate,
    ItemCaseRef,
    ItemError,
    JudgeConfig,
    PrincipalRef,
    Run,
    RunItem,
    RunOrigin,
    RunStatus,
    Safety,
    Suite,
    SuitePin,
    to_document,
)
from daimon.core.evals.runner.harness import harness_price
from daimon.core.evals.service import (
    BlindRun,
    EvalForbidden,
    EvalNotFound,
    EvalRefused,
    EvalService,
)
from daimon.core.evals.validate import suite_problems
from daimon.core.pricing import ProviderPrice
from daimon.core.stores import eval_runs, eval_target_logins
from daimon.core.stores import evals as store
from pydantic import BaseModel, ConfigDict, Field
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

MAX_ITEMS: Final = 5_000
TARGET_BACKENDS: Final = frozenset({"claude_code", "codex_cli", "probe"})
_ENDED: Final[frozenset[RunStatus]] = frozenset({"done", "partial", "cancelled", "failed"})


class RunDraft(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    suite: SuitePin
    arm_ids: list[str] = Field(min_length=1)
    case_ids: list[str] | None = None
    repeats: int = Field(default=1, ge=1, le=20)
    judge_ids: list[str] = []
    name: str | None = Field(default=None, max_length=200)
    safety: Safety = "read_only"
    """What live targets may do: read-only tools only, or writes short of a confirm."""


@dataclass(frozen=True)
class _Plan:
    suite: store.SuiteRow
    version: int
    cases: list[tuple[store.CaseRevisionRow, Case]]
    arms: list[Arm]
    judges: list[JudgeConfig]
    estimate: Estimate


def target_refusal(
    suite: Suite, cases: Sequence[Case], arms: Sequence[Arm], safety: Safety,
    logins: Collection[tuple[str, str]],
) -> str | None:  # fmt: skip
    """Why a run of `cases` on `arms` cannot reach its live targets, or None. `logins` holds
    the (url, profile) pairs the suite has a login for."""
    if problems := suite_problems(suite, cases):
        return problems[0]
    profiles = {p.id for p in suite.context_profiles or ()}
    for arm in arms:
        wanted = arm.live.context_profile if arm.live else None
        if wanted is not None and wanted not in profiles:
            return f"Arm {arm.id} names a context profile this suite lacks: {wanted}."
    declared = {t.name: t for t in suite.targets or ()}
    for mapped in (t for c in cases for t in c.world.targets or ()):
        target = declared[mapped.name]
        needed = {p.profile for p in mapped.personas.values()}
        needed |= {target.reset.as_} if target.reset else set()
        if missing := sorted(p for p in needed if (target.url, p) not in logins):
            return (f"Target {target.name} has no login for {missing[0]}. Ask an admin or an "
                    "owner to add it on the suite's page.")  # fmt: skip
        if safety == "draft_then_cancel" and target.confirm is None:
            return f"Target {target.name} can't tell a confirm from a draft. Run it read-only."
        if any(a.live is None or a.live.backend not in TARGET_BACKENDS for a in arms):
            return "Cases with a live target run only on CLI or probe arms. Pick those arms."
    return None


def item_key(case_id: str, arm_id: str, repeat: int) -> str:
    key = f"{case_id}:{arm_id}:{repeat}"
    return key if len(key) <= 128 else f"item-{hashlib.sha256(key.encode()).hexdigest()[:32]}"


def _daimon_version() -> str | None:
    try:
        return version("daimon-core")
    except PackageNotFoundError:
        return None


def _newest(run: Run) -> datetime:
    at = run.started_at or (run.estimate.at if run.estimate else None)
    return at or datetime.min.replace(tzinfo=UTC)


class RunService:
    def __init__(
        self,
        sessions: async_sessionmaker[AsyncSession],
        settings: Settings,
        evals: EvalService,
        *,
        clock: Callable[[], datetime] = lambda: datetime.now(UTC),
    ) -> None:
        self._sessions = sessions
        self._settings = settings
        self._evals = evals
        self._clock = clock

    async def _plan(self, session: AsyncSession, actor: Subject, draft: RunDraft) -> _Plan:
        suite, role, number = await self._evals.version_access(
            session, actor, draft.suite.id, draft.suite.version, "edit"
        )
        document = await store.suite_document(session, suite_id=suite.id, version=number)
        assert document is not None
        pinned = Suite.model_validate(document)
        rows = await store.version_cases(session, suite_id=suite.id, version=number)
        if draft.case_ids is not None:
            unknown = set(draft.case_ids) - {r.key for r in rows}
            if unknown:
                raise EvalNotFound(f"This suite version has no case {sorted(unknown)[0]}.")
            rows = [r for r in rows if r.key in draft.case_ids]
        if not rows:
            raise EvalRefused("Pick at least one case to run.")
        arms: list[Arm] = []
        for arm_id in dict.fromkeys(draft.arm_ids):
            row = await store.arm_by_key(session, tenant_id=actor.tenant_id, key=arm_id)
            if row is None:
                raise EvalNotFound(f"No arm {arm_id} here.")
            arms.append(Arm.model_validate(row.document))
        if not any(a.kind == "live" and a.live is not None for a in arms):
            raise EvalRefused("Pick at least one arm to run.")
        models = {a.live.model for a in arms if a.live is not None and a.live.backend == "harness"}
        harness: dict[str, ProviderPrice] = {}
        if models:
            tenant = await eval_tenant(self._sessions)
            for model in models:
                if (
                    found := await harness_price(session, tenant, model, settings=self._settings)
                ) is not None:
                    harness[model] = found  # fmt: skip
        if any(a.live is not None and not priced(a.live, harness) for a in arms):
            raise EvalRefused("An arm's model has no known price, so a cap can't hold it. "
                              "Pick another model.")  # fmt: skip
        offered = {j.id: j for j in (pinned.defaults and pinned.defaults.judges) or []}
        if missing := [j for j in draft.judge_ids if j not in offered]:
            raise EvalNotFound(f"This suite has no judge {missing[0]}.")
        cases = [(r, Case.model_validate(r.document)) for r in rows]
        live_targets = any(c.world.targets for _, c in cases)
        if live_targets and role != "owner":
            raise EvalForbidden("Ask an admin or the suite's owner to run cases with a live "
                                "target.")  # fmt: skip
        if live_targets and draft.safety == "draft_then_cancel" and not actor.is_admin:
            raise EvalForbidden("Ask an admin or an owner to run writes against a live target.")
        if live_targets:
            logins = await eval_target_logins.list_set(session, suite_id=suite.id)
            refused = target_refusal(pinned, [c for _, c in cases], arms, draft.safety, logins)
            if refused is not None:
                raise EvalRefused(refused)
        if len(cases) * len(arms) * draft.repeats > MAX_ITEMS:
            raise EvalRefused(f"Runs hold at most {MAX_ITEMS} items. Pick fewer cases.")
        prior: dict[str, list[float]] = {}
        for arm in arms:
            if arm.config_hash is not None:
                prior[arm.id] = await eval_runs.prior_item_costs(
                    session, tenant_id=actor.tenant_id, arm_id=arm.id,
                    config_hash=arm.config_hash, case_keys=[r.key for r in rows],
                )  # fmt: skip
        settings = self._settings.evals
        estimate = estimate_run(
            [c for _, c in cases], arms, draft.repeats, [offered[j] for j in draft.judge_ids],
            prior=prior, simulator_model=settings.simulator_model,
            sandbox_rate_usd_per_hour=float(settings.sandbox_rate_usd_per_hour), at=self._clock(),
            markup=float(self._settings.billing.markup), harness=harness,
        )  # fmt: skip
        return _Plan(
            suite=suite, version=number, cases=cases, arms=arms,
            judges=[offered[j] for j in draft.judge_ids], estimate=estimate,
        )  # fmt: skip

    async def estimate(self, actor: Subject, draft: RunDraft) -> Estimate:
        """What the draft should cost, billed; editors and owners of its suite only."""
        await self._evals.check_on(actor)
        async with self._sessions() as session:
            plan = await self._plan(session, actor, draft)
        return plan.estimate

    async def start(self, actor: Subject, draft: RunDraft, *, cap_usd: float) -> Run:
        """Queue a run with a spending cap, billed to the workspace under the person who starts
        it. The workspace's credits and their allowance bound it, checked here and before each
        item."""
        await self._evals.check_on(actor)
        if not cap_usd > 0:
            raise EvalRefused("Set a spend cap first.")
        now, payer = self._clock(), billing.payer_of(actor)
        async with self._sessions() as session:
            funded = await billing.is_funded(
                session, tenant_id=actor.tenant_id, payer=payer,
                markup=self._settings.billing.markup, now=now,
            )  # fmt: skip
        if not funded:
            raise EvalRefused("Runs are paused: the workspace's credits or your allowance are "
                              "used up.")  # fmt: skip
        async with self._sessions() as session, session.begin():
            plan = await self._plan(session, actor, draft)
            run_id = new_run_id()
            run = Run(
                id=run_id, name=draft.name,
                suite=SuitePin(id=plan.suite.key, version=plan.version),
                arms=plan.arms, case_ids=draft.case_ids, repeats=draft.repeats,
                judges=plan.judges or None, status="approved", safety=draft.safety,
                origin=RunOrigin(kind="local", daimon_version=_daimon_version()),
                estimate=plan.estimate,
                approval=Approval(by=PrincipalRef(kind="person", id=actor.key), at=now,
                                  cap_usd=cap_usd),
                ext={billing.BILLED_TO: payer.model_dump()},
            )  # fmt: skip
            items = [
                RunItem(
                    id=item_key(row.key, arm.id, repeat), run_id=run_id,
                    case=ItemCaseRef(id=row.key, revision=row.revision, hash=row.sha256),
                    arm_id=arm.id, repeat=repeat, status="pending",
                )
                for row, _ in plan.cases
                for arm in plan.arms
                if arm.kind == "live"
                for repeat in range(draft.repeats)
            ]  # fmt: skip
            stored = await store.add_run(
                session, tenant_id=actor.tenant_id, suite_id=plan.suite.id,
                document=to_document(run), items=[(to_document(i), ()) for i in items],
                scores=[], reviews=[], created_by=actor.key,
            )  # fmt: skip
            await eval_runs.set_cap(session, run_id=stored, cap_usd=cap_usd)
        return run

    async def cancel(self, actor: Subject, run_id: str) -> Run:
        """Stop a run: no more items start, and workers interrupt the running ones."""
        await self._evals.check_on(actor)
        now = self._clock()
        async with self._sessions() as session, session.begin():
            row, _ = await self._evals.run_access(session, actor, run_id, "edit")
            if row.status in _ENDED:
                return Run.model_validate(row.document)
            updated = await store.update_run(
                session, run_id=row.id,
                change=lambda d: {**d, "status": "cancelled", "finished_at": now.isoformat()},
            )  # fmt: skip
            await eval_runs.close_items(
                session, run_id=row.id, status="cancelled",
                error=to_document(ItemError(kind="cancelled", message="the run was cancelled")),
            )  # fmt: skip
        return Run.model_validate(updated.document)

    async def runs(self, actor: Subject, suite_id: str | None = None) -> list[Run]:
        """Runs of the suites the actor may see outside review, newest first."""
        summaries = [s for s in await self._evals.suites(actor) if s.role != "reviewer"]
        found: list[Run] = []
        async with self._sessions() as session:
            for summary in summaries:
                if suite_id is not None and summary.id != suite_id:
                    continue
                suite = await store.suite_by_key(session, tenant_id=actor.tenant_id, key=summary.id)
                assert suite is not None
                for row in await store.runs_of_suite(session, suite_id=suite.id):
                    found.append(Run.model_validate(row.document))
        return sorted(found, key=_newest, reverse=True)

    async def status(self, actor: Subject, run_id: str) -> Run | BlindRun:
        return await self._evals.run(actor, run_id)
