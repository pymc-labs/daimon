"""A name a Daimon record holds means that record on every path; only other names go to Anthropic.

Found by AST: every lookup of an agent or environment by name (`resolve_agent`,
`resolve_environment`, `find_agent_id_cached`) passes `records`, so it takes the
record first (`daimon.core.ma_resolver.named_record`) and, with no Anthropic key,
seeds the defaults as records and reads them again. An environment lookup also
(`resolve_environment`, `find_environment_by_daimon_tag`) names the agent it serves
(`ma_index.environment_records`), so an agent kept at Anthropic never gets a record's
environment; a read of every environment a name holds is listed with its reason. A
record read by name
anywhere else is a second copy of the rule, unless listed below with its reason.
No database -- this reads the source.
"""

from __future__ import annotations

import ast
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[2]
PACKAGES = REPO_ROOT / "packages"

LOOKUPS = frozenset({"resolve_agent", "resolve_environment", "find_agent_id_cached"})
RECORD_READS = frozenset({"resolve_owned_agent"})
ENVIRONMENT_LOOKUPS = frozenset({"resolve_environment", "find_environment_by_daimon_tag"})

# Modules that read every environment a name holds, and why.
ALL_NAMED_ENVIRONMENTS: dict[str, str] = {
    "core/daimon/core/defaults/ma_index.py": "`find_environment_by_daimon_tag`, the rule itself",
    "core/daimon/core/channel_environments.py": (
        "a channel's pick serves Claude's agents and Daimon's own, so its network is open "
        "when either environment of the name is"
    ),
    "core/daimon/core/turn/selfhosted_records.py": (
        "the first of Daimon's own agents in an environment gets a record of Anthropic's one"
    ),
    "core/daimon/core/environment_admin.py": "a create asks whether the name is taken",
    "core/daimon/core/defaults/reconcile_environments.py": (
        "the defaults apply reconciles Anthropic's environments, with no records"
    ),
    "adapters/mcp/daimon/adapters/mcp/tools/environments.py": (
        "a create asks whether the name is taken"
    ),
    "adapters/cli/daimon/adapters/cli/commands/environments.py": (
        "a create or fork asks whether the name is taken"
    ),
}

# Modules that read a record by name themselves, and why.
OWN_RECORD_READS: dict[str, str] = {
    "core/daimon/core/ma_resolver.py": "`named_record`, the rule itself",
    "core/daimon/core/defaults/owned.py": (
        "the defaults apply asks whether a name is taken before it creates a record, not which "
        "agent answers to it"
    ),
}


def _sources() -> dict[str, ast.Module]:
    return {
        path.relative_to(PACKAGES).as_posix(): ast.parse(path.read_text())
        for path in sorted(PACKAGES.glob("*/**/daimon/**/*.py"))
        if "tests" not in path.parts
    }


def _calls(tree: ast.AST, names: frozenset[str]) -> list[ast.Call]:
    def name(call: ast.Call) -> str | None:
        func = call.func
        return func.attr if isinstance(func, ast.Attribute) else getattr(func, "id", None)

    return [n for n in ast.walk(tree) if isinstance(n, ast.Call) and name(n) in names]


SOURCES = _sources()


def test_every_name_lookup_takes_the_record_a_name_holds_first() -> None:
    lookups = {
        f"{module}:{call.lineno}": call
        for module, tree in SOURCES.items()
        for call in _calls(tree, LOOKUPS)
    }
    missing = [
        where for where, call in lookups.items() if "records" not in {k.arg for k in call.keywords}
    ]

    assert len(lookups) >= 9, f"the scan found too few lookups: {sorted(lookups)}"
    assert not missing, f"lookups by name that skip the Daimon records: {missing}"


def test_every_environment_lookup_names_the_agent_it_serves() -> None:
    lookups = [
        f"{module}:{call.lineno}"
        for module, tree in SOURCES.items()
        for call in _calls(tree, ENVIRONMENT_LOOKUPS)
        if "agent_id" not in {k.arg for k in call.keywords}
    ]

    assert not lookups, f"environment lookups that could hand a Claude agent a record: {lookups}"


def test_every_read_of_all_a_names_environments_is_listed() -> None:
    readers = {
        module
        for module, tree in SOURCES.items()
        if _calls(tree, frozenset({"find_environments_by_daimon_tag"}))
    }

    assert readers == set(ALL_NAMED_ENVIRONMENTS), (
        f"take one environment through `find_environment_by_daimon_tag`, or list the module "
        f"with its reason: {sorted(readers ^ set(ALL_NAMED_ENVIRONMENTS))}"
    )


def test_no_path_reads_a_record_by_name_outside_the_rule() -> None:
    readers = {module for module, tree in SOURCES.items() if _calls(tree, RECORD_READS)}

    assert readers == set(OWN_RECORD_READS), (
        f"read through `ma_resolver.named_record`, or list the module with its reason: "
        f"{sorted(readers ^ set(OWN_RECORD_READS))}"
    )
