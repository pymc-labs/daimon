from __future__ import annotations

import json
import socket
import subprocess
import sys
from collections.abc import Callable
from datetime import timedelta
from pathlib import Path

import pytest
from pydantic import ValidationError

from qa.live import __main__ as cli
from qa.live import discord
from qa.live.config import SCOPE_ENV, Config, Pricing, Target, load_config, write_example
from qa.live.cost import Ledger, estimate
from qa.live.discord import DiscordBackend
from qa.live.schema import Assertion, Scenario, Step, load_catalog
from qa.live.tests.conftest import PROD_GUILD, SCOPE, STAGING_GUILD, prod_target, staging_target
from qa.live.types import Usage, utcnow


@pytest.mark.parametrize(
    "values",
    [
        {"do": "mention"},
        {"do": "burst", "texts": []},
        {"do": "wait", "s": -1},
        {"do": "react", "emoji": "👍"},
        {"do": "new_unknown_kind"},
        {"do": "headless_interrupt", "text": "work"},
    ],
)
def test_invalid_steps_rejected(values: dict[str, object]) -> None:
    with pytest.raises(ValidationError):
        Step.model_validate(values)


@pytest.mark.parametrize(
    "values",
    [
        {"kind": "text_present", "turn": 1},
        {"kind": "text_present", "turn": 1, "pattern": "["},
        {"kind": "done_within_s", "turn": 1},
        {"kind": "log_absent", "turn": 1},
        {"kind": "attachments", "turn": 1, "min": 2, "max": 1},
        {"kind": "interrupt_within_s"},
    ],
)
def test_invalid_assertions_rejected(values: dict[str, object]) -> None:
    with pytest.raises((ValueError, ExceptionGroup)):
        Assertion.model_validate(values)


def test_catalog_uses_external_directory_and_rejects_duplicates(
    tmp_path: Path, scenario: Scenario
) -> None:
    import yaml

    root = tmp_path / "scenarios"
    root.mkdir()
    value = yaml.safe_dump(scenario.model_dump(by_alias=True))
    (root / "one.yaml").write_text(value)
    assert load_catalog(tmp_path)[0].id == scenario.id
    (root / "two.yaml").write_text(value)
    with pytest.raises(ValueError, match="duplicate"):
        load_catalog(tmp_path)


def test_empty_catalog_and_human_checklist_fail(tmp_path: Path, scenario: Scenario) -> None:
    with pytest.raises(ValueError, match="no scenarios"):
        load_catalog(tmp_path)
    with pytest.raises(ValidationError, match="human checklist"):
        Scenario.model_validate(scenario.model_dump(by_alias=True) | {"set": "B"})


def test_trigger_count_canary_and_weekly_restart(scenario: Scenario) -> None:
    original = scenario.model_dump(by_alias=True)
    for changes in [
        {"est_turns": 1},
        {"assert": [{"kind": "text_present", "turn": 3, "pattern": "x"}]},
        {"setup": [{"do": "restart_workers"}]},
    ]:
        with pytest.raises(ValidationError):
            Scenario.model_validate(original | changes)


def test_only_exact_model_and_qa_guild(pricing: Pricing) -> None:
    with pytest.raises(ValidationError):
        Config.model_validate({"pricing": pricing.model_dump(), "model": "claude-sonnet-4-5"})
    with pytest.raises(ValidationError, match="QA guild"):
        Config(pricing=pricing, staging=staging_target(guild_id="customer"))
    with pytest.raises(ValidationError, match="customer"):
        Config(pricing=pricing, prod=Target(guild_allowlist=["customer"]))
    config = Config(pricing=pricing)
    assert config.models.backends["anthropic"].primary == "claude-haiku-5-5"
    with pytest.raises(ValueError, match="disabled"):
        config.target("prod")
    with pytest.raises(ValidationError, match="explicitly allowed"):
        Config(pricing=pricing, prod=prod_target(guild_allowlist=[]))


def _unset(monkeypatch: pytest.MonkeyPatch, path: Path) -> None:
    monkeypatch.delenv(SCOPE_ENV)


def _missing(monkeypatch: pytest.MonkeyPatch, path: Path) -> None:
    path.unlink()


def _malformed(monkeypatch: pytest.MonkeyPatch, path: Path) -> None:
    path.write_text("{")


def _overlap(monkeypatch: pytest.MonkeyPatch, path: Path) -> None:
    path.write_text(json.dumps(SCOPE | {"prod_guild_ids": [STAGING_GUILD]}))


def _blank_id(monkeypatch: pytest.MonkeyPatch, path: Path) -> None:
    path.write_text(json.dumps(SCOPE | {"prod_guild_ids": [""]}))


def _revoked(monkeypatch: pytest.MonkeyPatch, path: Path) -> None:
    path.write_text(json.dumps(SCOPE | {"prod_guild_ids": []}))


def _refuses_before_any_driver(
    config: Config,
    env: str,
    match: str,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Both entrances refuse: `python -m qa.live canary` and the backend's constructor."""
    built: list[object] = []

    def no_driver(*args: object, **kwargs: object) -> None:
        built.append(args)
        raise AssertionError("a driver or backend was built")

    with monkeypatch.context() as patch:
        patch.setattr(discord, "load_driver", no_driver)
        patch.setattr(subprocess, "run", no_driver)
        patch.setattr(socket.socket, "connect", no_driver)
        with pytest.raises(ValueError, match=match):
            DiscordBackend(config, env)
        patch.setattr(cli, "DiscordBackend", no_driver)
        patch.setattr(cli, "load_catalog", lambda path: [])
        patch.setattr(cli, "load_config", lambda path: config)
        ledger = tmp_path / "ledger.jsonl"
        argv = ["qa.live", "canary", "--go", "--env", env, "--ledger", str(ledger)]
        patch.setattr(sys, "argv", argv)
        with pytest.raises(ValueError, match=match):
            cli.main()
    assert built == [] and not ledger.exists()


@pytest.mark.parametrize(
    ("break_scope", "env", "match"),
    [
        (_unset, "staging", "set DAIMON_QA_SCOPE_FILE"),
        (_missing, "staging", "not readable"),
        (_malformed, "staging", "Invalid JSON"),
        (_overlap, "prod", "also listed as production"),
        (_blank_id, "prod", "pattern"),
        (_revoked, "prod", "disabled|customer"),
    ],
)
def test_bad_scope_refuses_before_any_driver(
    break_scope: Callable[[pytest.MonkeyPatch, Path], None],
    env: str,
    match: str,
    pricing: Pricing,
    scope_file: Path,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    config = Config(pricing=pricing, staging=staging_target(), prod=prod_target())
    break_scope(monkeypatch, scope_file)
    with pytest.raises(ValueError, match=match):
        Config(pricing=pricing, staging=staging_target(), prod=prod_target())
    _refuses_before_any_driver(config, env, match, tmp_path, monkeypatch)


@pytest.mark.parametrize(
    ("env", "field", "value", "match"),
    [
        ("prod", "guild_allowlist", [], "explicitly allowed"),
        ("prod", "guild_id", "300000000000000001", "disabled"),
        ("prod", "backend", "openai", "Claude Haiku"),
        ("prod", "daimon_id", "", "incomplete"),
        ("prod", "qa_user_ids", [], "incomplete"),
        ("prod", "qa_user_ids", ["someone"], "incomplete"),
        ("prod", "category_id", " ", "incomplete"),
        ("prod", "project", "  ", "incomplete"),
        ("staging", "guild_id", "200000000000000001", "QA guild"),
        ("staging", "daimon_id", "", "incomplete"),
        ("staging", "warm_url", "", "incomplete"),
    ],
)
def test_target_changed_after_validation_refuses_before_any_driver(
    env: str,
    field: str,
    value: object,
    match: str,
    pricing: Pricing,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    config = Config(pricing=pricing, staging=staging_target(), prod=prod_target())
    assert config.target(env)
    setattr(config.staging if env == "staging" else config.prod, field, value)
    _refuses_before_any_driver(config, env, match, tmp_path, monkeypatch)


def test_prod_guild_outside_this_runs_allow_list_is_refused(
    pricing: Pricing, scope_file: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """In the scope file is not enough: this run's config must allow the guild too."""
    other = "300000000000000001"
    scope_file.write_text(json.dumps(SCOPE | {"prod_guild_ids": [PROD_GUILD, other]}))
    config = Config(pricing=pricing, prod=prod_target())
    config.prod.guild_id = other
    _refuses_before_any_driver(config, "prod", "explicitly allowed", tmp_path, monkeypatch)


def test_example_config_never_replaces_a_file(tmp_path: Path) -> None:
    path = tmp_path / "config.json"
    path.write_bytes(b"keep")
    with pytest.raises(FileExistsError):
        write_example(path)
    assert path.read_bytes() == b"keep"


def test_generated_example_names_no_deployment(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.delenv(SCOPE_ENV)
    path = tmp_path / "config.json"
    write_example(path)
    config = load_config(path)
    for target in (config.staging, config.prod):
        ids = (target.guild_id, target.category_id, target.daimon_id, target.project)
        assert ids == ("", "", "", "") and target.qa_user_ids == [] and target.warm_url == ""
        assert not target.enabled
    assert config.alerts.command == []
    assert "pymc" not in path.read_text()
    with pytest.raises(ValueError, match="disabled"):
        config.target("staging")


def test_estimate_includes_all_judges(pricing: Pricing, scenario: Scenario) -> None:
    scenario.assertions = [
        Assertion(kind="judge", turn=1, rubric="one"),
        Assertion(kind="judge", turn=2, rubric="two"),
    ]
    assert estimate(scenario, pricing) == pytest.approx(0.527)


def test_daily_cap_shared_receipts_and_reservations(ledger: Ledger) -> None:
    ledger.path.parent.mkdir(parents=True)
    yesterday = utcnow() - timedelta(days=1)
    ledger.path.write_text(
        json.dumps({"ts": yesterday.isoformat(), "usd": 9})
        + "\n"
        + json.dumps({"ts": utcnow().isoformat(), "usd": 8.5})
        + "\n"
    )
    ledger.reserve("a", 1)
    with pytest.raises(ValueError, match="cap"):
        Ledger(ledger.path).reserve("b", 0.6)
    ledger.reserve("b", 0.5)
    ledger.receipt("a", [Usage(usd=0.1, source="turn_outcomes")], 1)
    assert "a" not in json.loads(ledger.reservations.read_text())
    Ledger(ledger.path).reserve("c", 0.8)


def test_unknown_usage_retains_estimate(ledger: Ledger) -> None:
    ledger.reserve("a", 0.5)
    ledger.receipt("a", [Usage()], 0.5)
    row = json.loads(ledger.path.read_text())
    assert row["usd"] == 0.5
    assert row["actual_usd"] is None
    assert row["accounting"] == "conservative_estimate"


def test_corrupt_ledger_fails_closed(ledger: Ledger) -> None:
    ledger.path.parent.mkdir(parents=True)
    ledger.path.write_text("not-json\n")
    with pytest.raises(ValueError):
        ledger.reserve("a", 0.1)


@pytest.mark.parametrize("usd", [-1, float("nan"), float("inf")])
def test_nonfinite_or_negative_estimate_refused(ledger: Ledger, usd: float) -> None:
    with pytest.raises(ValueError):
        ledger.reserve("a", usd)


def test_declared_proposals_are_pending_entries(tmp_path: Path, scenario: Scenario) -> None:
    import yaml

    from qa.live.schema import ProposedScenario

    values = scenario.model_dump(by_alias=True)
    values["steps"][2]["mention"] = True
    values["assert"] = [{"kind": "answer_part_gap_s", "turn": 2, "max": 3}]
    (tmp_path / "proposal.yaml").write_text(yaml.safe_dump(values))
    entry = load_catalog(tmp_path)[0]
    assert isinstance(entry, ProposedScenario)
    assert "assertion answer_part_gap_s" in entry.unsupported


def test_invalid_known_step_not_hidden_by_proposal(tmp_path: Path, scenario: Scenario) -> None:
    import yaml

    values = scenario.model_dump(by_alias=True)
    values["steps"][0].pop("text")
    values["assert"] = [{"kind": "answer_part_gap_s", "turn": 2, "max": 3}]
    (tmp_path / "invalid.yaml").write_text(yaml.safe_dump(values))
    with pytest.raises(ValueError):
        load_catalog(tmp_path)


@pytest.mark.parametrize(
    "assertion",
    [
        {"kind": "reaction_present", "turn": 2, "emoji": "👍", "within_s": 5},
    ],
)
def test_unimplemented_parameter_semantics_are_pending(
    tmp_path: Path, scenario: Scenario, assertion: dict[str, object]
) -> None:
    import yaml

    from qa.live.schema import ProposedScenario

    values = scenario.model_dump(by_alias=True)
    values["assert"] = [assertion]
    (tmp_path / "later.yaml").write_text(yaml.safe_dump(values))
    entry = load_catalog(tmp_path)[0]
    assert isinstance(entry, ProposedScenario)
    assert entry.unsupported


def test_approved_placeholders_and_regex_quantifiers_load(
    tmp_path: Path, scenario: Scenario
) -> None:
    import yaml

    values = scenario.model_dump(by_alias=True)
    values["assert"][0]["pattern"] = "[a-z]{12}"
    (tmp_path / "valid.yaml").write_text(yaml.safe_dump(values))
    assert isinstance(load_catalog(tmp_path)[0], Scenario)
    values["steps"][0]["text"] = "Use {nonce}"
    (tmp_path / "valid.yaml").write_text(yaml.safe_dump(values))
    assert isinstance(load_catalog(tmp_path)[0], Scenario)


def test_attachment_resolves_against_catalog_root(tmp_path: Path, scenario: Scenario) -> None:
    import yaml

    root = tmp_path / "scenarios"
    root.mkdir()
    fixtures = tmp_path / "fixtures"
    fixtures.mkdir()
    asset = fixtures / "test.csv"
    asset.write_text("n\n1\n")
    values = scenario.model_dump(by_alias=True)
    values["steps"][0]["file"] = "fixtures/test.csv"
    (root / "one.yaml").write_text(yaml.safe_dump(values))
    entry = load_catalog(tmp_path)[0]
    assert isinstance(entry, Scenario)
    assert entry.steps[0].file == str(asset.resolve())
    asset.unlink()
    with pytest.raises(ValueError, match="attachment not found"):
        load_catalog(tmp_path)


def test_manual_checklist_with_no_automated_steps(scenario: Scenario) -> None:
    entry = Scenario.model_validate(
        scenario.model_dump(by_alias=True)
        | {
            "set": "B",
            "tier": "manual",
            "est_turns": 0,
            "steps": [],
            "assert": [],
            "human": [{"click": "Open the panel", "expect": "The panel opens"}],
        }
    )
    assert entry.set == "B"


@pytest.mark.parametrize("section", ["steps", "assert"])
def test_unknown_kind_only_makes_its_scenario_pending(
    section: str, tmp_path: Path, scenario: Scenario
) -> None:
    import yaml

    from qa.live.schema import ProposedScenario

    values = scenario.model_dump(by_alias=True)
    (tmp_path / "supported.yaml").write_text(yaml.safe_dump(values))
    values["id"] = "QA-FUTURE"
    values["tier"] = "full"
    values[section].append({"do" if section == "steps" else "kind": "future_kind", "future_arg": 2})
    (tmp_path / "future.yaml").write_text(yaml.safe_dump(values))
    entries = load_catalog(tmp_path)
    assert len(entries) == 2
    future = next(entry for entry in entries if entry.id == "QA-FUTURE")
    assert isinstance(future, ProposedScenario)
    assert any("future_kind" in feature for feature in future.unsupported)
    assert isinstance(next(entry for entry in entries if entry.id == scenario.id), Scenario)


def test_approved_ledger_kind_is_typed_pending(tmp_path: Path, scenario: Scenario) -> None:
    import yaml

    from qa.live.schema import ProposedScenario

    values = scenario.model_dump(by_alias=True)
    values["assert"] = [{"kind": "ledger_debits", "channel": "default", "count": 1}]
    (tmp_path / "ledger.yaml").write_text(yaml.safe_dump(values))
    entry = load_catalog(tmp_path)[0]
    assert isinstance(entry, ProposedScenario)
    assert "assertion ledger_debits" in entry.unsupported


@pytest.mark.parametrize("section", ["setup", "steps", "assert", "teardown"])
def test_canary_unknown_kind_fails_catalog_validation(
    section: str, tmp_path: Path, scenario: Scenario
) -> None:
    import yaml

    values = scenario.model_dump(by_alias=True)
    values[section].append({"kind" if section == "assert" else "do": "typo_kind"})
    (tmp_path / "canary.yaml").write_text(yaml.safe_dump(values))
    with pytest.raises(ValueError, match="unknown .* kind in canary: typo_kind"):
        load_catalog(tmp_path)


def test_canary_approved_unimplemented_kind_remains_pending(
    tmp_path: Path, scenario: Scenario
) -> None:
    import yaml

    from qa.live.schema import ProposedScenario

    values = scenario.model_dump(by_alias=True)
    values["assert"].append({"kind": "ledger_debits", "channel": "default", "count": 1})
    (tmp_path / "canary.yaml").write_text(yaml.safe_dump(values))
    assert isinstance(load_catalog(tmp_path)[0], ProposedScenario)


def test_charged_uses_only_final_run_receipts(tmp_path: Path) -> None:
    from qa.live.cost import Ledger
    from qa.live.types import Usage

    ledger = Ledger(tmp_path / "ledger.jsonl")
    ledger.reserve("manual", 0.2)
    ledger.reserve("canary", 0.1)
    ledger.receipt("canary", [Usage(usd=0.01, source="turn_outcomes")], 0.1)
    assert ledger.charged({"canary"}) == pytest.approx(0.01)
    ledger.receipt("manual", [Usage(usd=0.02, source="turn_outcomes")], 0.2)
    assert ledger.charged({"canary"}) == pytest.approx(0.01)
