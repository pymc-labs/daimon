"""Operator-supplied configuration. Production remains disabled by default."""

from __future__ import annotations

import os
import re
from pathlib import Path
from typing import Annotated, Literal, Self

from pydantic import Field, StringConstraints, model_validator

from qa.live.billing import BillingSchedule, approved_rates
from qa.live.models import BackendName, ModelPolicy
from qa.live.schema import Contract

SCOPE_ENV = "DAIMON_QA_SCOPE_FILE"
DECIMAL_ID = r"^[0-9]+$"
Id = Annotated[str, StringConstraints(pattern=DECIMAL_ID)]
Project = Annotated[str, StringConstraints(pattern=r"\S")]


class QaScope(Contract):
    """Where live QA may act. Read from its own file, so a run's config cannot widen it."""

    staging_guild_id: Id
    staging_category_id: Id
    staging_project: Project
    prod_guild_ids: frozenset[Id] = frozenset()

    @model_validator(mode="after")
    def disjoint(self) -> Self:
        if self.staging_guild_id in self.prod_guild_ids:
            raise ValueError("the staging guild is also listed as production")
        return self


def load_scope() -> QaScope:
    path = os.environ.get(SCOPE_ENV)
    if not path:
        raise ValueError(f"set {SCOPE_ENV} to the QA scope file")
    try:
        text = Path(path).expanduser().read_text()
    except OSError as exc:
        raise ValueError(f"{SCOPE_ENV} is not readable") from exc
    return QaScope.model_validate_json(text)


class Target(Contract):
    guild_id: str = ""
    category_id: str = ""
    daimon_id: str = ""
    qa_user_ids: list[str] = Field(default_factory=list)
    project: str = ""
    enabled: bool = False
    guild_allowlist: list[str] = Field(default_factory=list)
    database_env: str = "DAIMON_QA_STAGING_DATABASE_URL"
    context: dict[str, str] = Field(default_factory=dict)
    warm_url: str = ""
    model_probe: list[str] = Field(default_factory=list)
    deployment_probe: list[str] = Field(default_factory=list)
    billing_probe: list[str] = Field(default_factory=list)
    qa_agent_name: str | None = None
    backend: BackendName = "anthropic"


class Pricing(Contract):
    per_turn_usd: float = Field(gt=0, allow_inf_nan=False)
    judge_input_per_million: float = Field(gt=0, allow_inf_nan=False)
    judge_output_per_million: float = Field(gt=0, allow_inf_nan=False)
    judge_input_token_limit: int = Field(default=12000, gt=0)


class Alerts(Contract):
    inbox: str = str(Path.home() / ".local/state/daimon-qa/alerts")
    command: list[str] = Field(default_factory=list)
    cooldown_s: int = Field(default=21600, ge=21600)
    pending_threshold: int = Field(default=3, ge=3)


class Schedule(Contract):
    staging_canary_interval_s: Literal[3600] = 3600
    prod_canary_interval_s: Literal[3600] = 3600
    catalog_runs_per_day: Literal[1] = 1
    catalog_budget_usd: float = Field(default=2, gt=0, le=10, allow_inf_nan=False)


def _check_staging(target: Target) -> None:
    scope = load_scope()
    if (target.guild_id, target.category_id) != (
        scope.staging_guild_id,
        scope.staging_category_id,
    ):
        raise ValueError("staging target must be the QA guild and category")
    if target.project != scope.staging_project:
        raise ValueError("staging logs must use the QA project")


def _check_prod_run(target: Target) -> None:
    if target.backend != "anthropic":
        raise ValueError("Scenario B production canaries require a Claude Haiku QA agent")
    if target.guild_id not in target.guild_allowlist:
        raise ValueError("production guild must be an explicitly allowed internal guild")


def _check_complete(target: Target, *required: str) -> None:
    ids = [target.guild_id, target.category_id, target.daimon_id, *target.qa_user_ids]
    if (
        not target.qa_user_ids
        or not all(re.fullmatch(DECIMAL_ID, value) for value in ids)
        or not all(value.strip() for value in (target.project, *required))
    ):
        raise ValueError("QA target is incomplete")


class Config(Contract):
    driver_path: str = str(Path.home() / ".config/daimon-qa/qa.py")
    models: ModelPolicy = Field(default_factory=ModelPolicy)
    billing_rates: dict[str, BillingSchedule] = Field(default_factory=approved_rates)
    pricing: Pricing
    staging: Target = Field(default_factory=Target)
    prod: Target = Field(default_factory=lambda: Target(database_env="DAIMON_QA_PROD_DATABASE_URL"))
    alerts: Alerts = Field(default_factory=Alerts)
    live_lock: str = "~/.local/state/daimon-qa/live-run.lock"
    admin_hooks: dict[str, list[str]] = Field(default_factory=dict)
    poll_interval_s: float = Field(default=4, gt=0)
    settle_s: float = Field(default=6, gt=0)
    fallback_watch_s: float = Field(default=180, gt=0, le=180)
    log_ingestion_delay_s: float = Field(default=45, ge=30, le=60)
    delete_retry_s: float = Field(default=2, gt=0, le=10)
    orphan_after_s: float = Field(default=3600, ge=3600)
    schedule: Schedule = Field(default_factory=Schedule)

    @model_validator(mode="after")
    def guard(self) -> Self:
        if self.staging.enabled or self.staging.guild_id or self.staging.category_id:
            _check_staging(self.staging)
        if self.prod.guild_allowlist and not (
            set(self.prod.guild_allowlist) <= load_scope().prod_guild_ids
        ):
            raise ValueError("production guild allow-list contains a customer guild")
        if self.prod.enabled:
            _check_prod_run(self.prod)
        return self

    def target(self, env: str) -> Target:
        """The target of one live run. Rechecks the scope: fields can change after validation."""
        if env == "staging":
            if not self.staging.enabled:
                raise ValueError("staging QA is disabled")
            _check_staging(self.staging)
            _check_complete(self.staging, self.staging.warm_url)
            return self.staging
        if env != "prod":
            raise ValueError("unknown environment")
        if not self.prod.enabled or self.prod.guild_id not in load_scope().prod_guild_ids:
            raise ValueError("production canary is disabled")
        _check_prod_run(self.prod)
        _check_complete(self.prod)
        return self.prod

    def validate_plan(
        self, catalog_estimate: float = 0, canary_estimate: float | None = None
    ) -> None:
        canaries = (
            24
            * 2
            * (canary_estimate if canary_estimate is not None else 2 * self.pricing.per_turn_usd)
        )
        if canaries + self.schedule.catalog_budget_usd > 10:
            raise ValueError("Scenario B hourly Haiku canaries plus catalog budget exceed $10/day")
        if catalog_estimate > self.schedule.catalog_budget_usd:
            raise ValueError("catalog estimate exceeds its daily Scenario B allocation")


def load_config(path: Path) -> Config:
    return Config.model_validate_json(path.read_text())


def write_example(path: Path) -> None:
    config = Config(
        pricing=Pricing(
            per_turn_usd=0.05,
            judge_input_per_million=1.0,
            judge_output_per_million=5.0,
        )
    )
    with path.open("x") as out:
        out.write(config.model_dump_json(indent=2) + "\n")
