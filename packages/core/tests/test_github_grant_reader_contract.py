"""Guard the two repository views across production call sites."""

from __future__ import annotations

import ast
from collections import Counter
from functools import cache
from pathlib import Path

from daimon.core.github_panel import may_read_grant_inventory

ROOT = Path(__file__).resolve().parents[3]
PRODUCTION = (ROOT / "packages/core/daimon", ROOT / "packages/adapters")
STORE = "packages/core/daimon/core/stores/"
DIRECT_GRANT_STORES = {
    f"{STORE}github_access.py": "canonical grant reader and writer",
    f"{STORE}github_connect.py": "grant setup and confirmation",
    f"{STORE}github_connected_repos.py": "operator inventory",
    f"{STORE}github_follow_org.py": "organization follow management",
    f"{STORE}github_issued_tokens.py": "issued-token cleanup and rotation inventory",
    f"{STORE}github_panel_grants.py": "setup panel grant management",
    f"{STORE}github_request_actions.py": "grant request decisions",
    f"{STORE}github_retirement_queries.py": "retirement inventory and guard",
    f"{STORE}integration_reads.py": "integration audit inventory",
    f"{STORE}spaces.py": "space administration projection",
    f"{STORE}tenants.py": "operator tenant counts",
}
INVENTORY_PROJECTION_CALLERS = {
    "packages/core/daimon/core/agent_github.py": "manager-only agent GitHub endpoint",
    "packages/core/daimon/core/github_connect_flow.py": "grant setup and confirmation",
    "packages/adapters/discord/daimon/adapters/discord/agent_setup/github_home.py": (
        "manager repository counts"
    ),
}
PLATFORM_INVENTORY_GATES = {
    "packages/adapters/discord/daimon/adapters/discord/agent_setup/details_view.py",
    "packages/adapters/discord/daimon/adapters/discord/agent_setup/github_home.py",
    # Slack home splits members from admins before reading agent inventory.
    "packages/adapters/slack/daimon/adapters/slack/agent_setup/github_repos_actions.py",
    "packages/adapters/teams/daimon/adapters/teams/setup_panel.py",
}
UNKNOWN_ASKERS = {
    ("packages/adapters/scheduler/daimon/adapters/scheduler/staged.py", "NO_ACCOUNT"): (
        1,
        "background Report-only reach has no account when a live session has none",
    ),
    ("packages/core/daimon/core/sessions.py", "DECLARED_REPOSITORIES"): (
        1,
        "session declaration must retain its asker",
    ),
    ("packages/core/daimon/core/sessions.py", "HEADLESS_SESSION"): (
        1,
        "routine owner or shared-thread identity must reach session creation",
    ),
    ("packages/core/daimon/core/github_app_session.py", "HEADLESS_SESSION"): (
        3,
        "nullable session account must become a typed requester identity",
    ),
    ("packages/core/daimon/core/github_app_session.py", "TOKEN_ROTATION"): (
        1,
        "rotation must read the original asker from the session",
    ),
    ("packages/core/daimon/core/stores/github_issued_tokens.py", "TOKEN_ROTATION"): (
        1,
        "rotation check must read the original asker from the session",
    ),
    ("packages/adapters/mcp/daimon/adapters/mcp/github_router.py", "ROUTER_SESSION"): (
        1,
        "router record must retain its original asker",
    ),
    ("packages/core/daimon/core/here_card.py", "AGENT_DETAILS"): (
        1,
        "details must carry the viewing account",
    ),
    ("packages/core/daimon/core/skill_sync/orchestrator.py", "SKILL_TOKEN"): (
        1,
        "skill import must identify the request or stay agent inventory",
    ),
    ("packages/core/daimon/core/repo_memory.py", "REPOSITORY_MEMORY"): (
        1,
        "routine or shared conversation may not identify a requester",
    ),
    ("packages/adapters/slack/daimon/adapters/slack/agent_setup/read.py", "AGENT_DETAILS"): (
        1,
        "Slack details loader must carry the viewing account",
    ),
    (
        "packages/adapters/slack/daimon/adapters/slack/agent_setup/github_repos_actions.py",
        "AGENT_DETAILS",
    ): (1, "read-only panel click has no account when no principal exists"),
    ("packages/adapters/teams/daimon/adapters/teams/setup_panel.py", "AGENT_DETAILS"): (
        2,
        "Teams details and member panel use a known account or typed unknown",
    ),
}


@cache
def _modules() -> list[tuple[str, ast.Module]]:
    result: list[tuple[str, ast.Module]] = []
    for folder in PRODUCTION:
        for path in folder.rglob("*.py"):
            if "tests" in path.parts:
                continue
            source = path.read_text()
            if not _relevant_source(source):
                continue
            result.append((str(path.relative_to(ROOT)), ast.parse(source)))
    return result


def _relevant_source(source: str) -> bool:
    return any(
        name in source
        for name in (
            "AgentGitHubGrant",
            "agent_github_grants",
            "list_live_grant_repositories",
            "list_agent_grants",
            "list_agent_repos",
            "request_repositories",
            "may_read_grant_inventory",
            "AskerNotKnown",
            "NoPerson",
            "person_level",
            "grant_profile",
            "github_user_access",
        )
    )


def test_grant_table_reads_stay_in_stores() -> None:
    violations: list[tuple[str, int, str]] = []
    for path, tree in _modules():
        if path.endswith("/_models.py"):
            continue
        if path in DIRECT_GRANT_STORES:
            continue
        for node in ast.walk(tree):
            if isinstance(node, ast.ImportFrom) and any(
                imported.name
                in {"AgentGitHubGrant", "list_live_grant_repositories", "list_agent_grants"}
                for imported in node.names
            ):
                violations.append((path, node.lineno, "direct grant import"))
            if isinstance(node, ast.Name) and node.id in {
                "AgentGitHubGrant",
                "list_live_grant_repositories",
                "list_agent_grants",
            }:
                violations.append((path, node.lineno, node.id))
            if isinstance(node, ast.Attribute) and node.attr in {
                "list_live_grant_repositories",
                "list_agent_grants",
            }:
                violations.append((path, node.lineno, node.attr))
            if isinstance(node, ast.Constant) and isinstance(node.value, str):
                sql = " ".join(node.value.lower().split())
                if "from agent_github_grants" in sql or "join agent_github_grants" in sql:
                    violations.append((path, node.lineno, "direct grant SQL"))
    assert violations == []


def test_request_reader_calls_supply_an_asker() -> None:
    calls: list[tuple[str, int]] = []
    missing: list[tuple[str, int]] = []
    for path, tree in _modules():
        for node in ast.walk(tree):
            if not isinstance(node, ast.Call):
                continue
            name = (
                node.func.id
                if isinstance(node.func, ast.Name)
                else node.func.attr
                if isinstance(node.func, ast.Attribute)
                else None
            )
            if name != "request_repositories":
                continue
            calls.append((path, node.lineno))
            if not any(keyword.arg == "asker" for keyword in node.keywords):
                missing.append((path, node.lineno))
    assert len(calls) >= 3, "the request reader must be used by each GitHub reach path"
    assert missing == []


def test_person_level_is_applied_only_by_the_request_reader() -> None:
    callers = {
        path
        for path, tree in _modules()
        if any(
            isinstance(node, ast.Call)
            and (
                isinstance(node.func, ast.Name)
                and node.func.id == "person_level"
                or isinstance(node.func, ast.Attribute)
                and node.func.attr == "person_level"
            )
            for node in ast.walk(tree)
        )
    }
    assert callers == {f"{STORE}github_access.py"}


def test_person_switch_is_resolved_in_the_feature_module() -> None:
    violations = [
        (path, line) for path, tree in _modules() for line in _person_switch_violations(path, tree)
    ]
    assert violations == []


_PERSON_SWITCH_MENTIONS = {
    "packages/core/daimon/core/features/registry.py",
    "packages/core/daimon/core/features/staged.py",
    "packages/adapters/scheduler/daimon/adapters/scheduler/staged.py",
    "packages/core/daimon/core/capability_tools.py",
    "packages/core/daimon/core/erasure.py",
    "packages/core/daimon/core/privacy.py",
}
_PERSON_SWITCH_READS = {
    "packages/core/daimon/core/features/staged.py",
    "packages/adapters/scheduler/daimon/adapters/scheduler/staged.py",
}
_FEATURE_READERS = {
    "switch_on",
    "feature_in",
    "feature_in_or_none",
    "place_feature",
    "place_feature_or_none",
    "place_guardrail",
    "resolve_features",
    "resolve_agent_features",
    "deployment_on",
    "may_turn_on",
    "get_feature_value",
    "list_feature_values",
    "place_values",
    "keyed_values",
    "list_agent_rows_with_value",
    "on",
    "value",
    "get",
}


def _person_switch_violations(path: str, tree: ast.Module) -> list[int]:
    docstrings = {
        id(node.body[0].value)
        for node in ast.walk(tree)
        if isinstance(node, (ast.Module, ast.ClassDef, ast.FunctionDef, ast.AsyncFunctionDef))
        and node.body
        and isinstance(node.body[0], ast.Expr)
        and isinstance(node.body[0].value, ast.Constant)
        and isinstance(node.body[0].value.value, str)
    }
    mentions = [
        node
        for node in ast.walk(tree)
        if isinstance(node, ast.Constant)
        and isinstance(node.value, str)
        and "github_user_access" in node.value
        and id(node) not in docstrings
    ]
    aliases = {
        target.id
        for node in ast.walk(tree)
        if isinstance(node, ast.Assign) and node.value in mentions
        for target in node.targets
        if isinstance(target, ast.Name)
    }
    aliases.update(
        node.target.id
        for node in ast.walk(tree)
        if isinstance(node, ast.AnnAssign)
        and node.value in mentions
        and isinstance(node.target, ast.Name)
    )

    def names_the_switch(node: ast.AST) -> bool:
        return any(
            sub in mentions or isinstance(sub, ast.Name) and sub.id in aliases
            for sub in ast.walk(node)
        )

    violations = [node.lineno for node in mentions] if path not in _PERSON_SWITCH_MENTIONS else []
    if path not in _PERSON_SWITCH_READS:
        for node in ast.walk(tree):
            if isinstance(node, ast.Call):
                name = (
                    node.func.id
                    if isinstance(node.func, ast.Name)
                    else getattr(node.func, "attr", "")
                )
                if name in _FEATURE_READERS and any(
                    names_the_switch(arg)
                    for arg in (*node.args, *(kw.value for kw in node.keywords))
                ):
                    violations.append(node.lineno)
            elif (
                isinstance(node, ast.Subscript)
                and isinstance(node.value, ast.Name)
                and node.value.id == "FEATURES"
                and names_the_switch(node.slice)
            ):
                violations.append(node.lineno)
    return violations


def test_person_switch_contract_catches_other_reader_shapes() -> None:
    for reader in ("switch_on", "feature_in", "place_feature"):
        tree = ast.parse(f'{reader}(session, tenant_id, "github_user_access")')
        assert _person_switch_violations("packages/core/daimon/core/other.py", tree)
        assert _person_switch_violations("packages/core/daimon/core/privacy.py", tree)
        alias_tree = ast.parse(f'KEY = "github_user_access"\n{reader}(session, tenant_id, KEY)')
        assert _person_switch_violations("packages/core/daimon/core/privacy.py", alias_tree)
    store_tree = ast.parse(
        'list_feature_values(session, tenant_id=tid, keys=["github_user_access"])'
    )
    assert _person_switch_violations("packages/core/daimon/core/privacy.py", store_tree)
    snapshot_tree = ast.parse('snapshot.value("github_user_access")')
    assert _person_switch_violations("packages/core/daimon/core/privacy.py", snapshot_tree)
    annotated_tree = ast.parse('KEY: str = "github_user_access"\nswitch_on(session, tid, KEY)')
    assert _person_switch_violations("packages/core/daimon/core/privacy.py", annotated_tree)


def test_discovery_includes_only_guarded_function_calls() -> None:
    for name in ("person_level", "_grant_profile", "NoPerson"):
        assert _relevant_source(f"from daimon.core.stores.github_access import {name}\n{name}()")


def test_grant_profile_is_private_to_the_grant_reader() -> None:
    callers = {
        path
        for path, tree in _modules()
        if any(
            isinstance(node, ast.Call)
            and (
                isinstance(node.func, ast.Name)
                and node.func.id in {"grant_profile", "_grant_profile"}
                or isinstance(node.func, ast.Attribute)
                and node.func.attr in {"grant_profile", "_grant_profile"}
            )
            for node in ast.walk(tree)
        )
    }
    assert callers == {f"{STORE}github_access.py"}


def test_inventory_projection_callers_are_reviewed() -> None:
    observed: set[str] = set()
    for path, tree in _modules():
        if path in DIRECT_GRANT_STORES:
            continue
        if any(
            isinstance(node, ast.Call)
            and (
                (isinstance(node.func, ast.Name) and node.func.id == "list_agent_repos")
                or (isinstance(node.func, ast.Attribute) and node.func.attr == "list_agent_repos")
            )
            for node in ast.walk(tree)
        ):
            observed.add(path)
    assert observed == set(INVENTORY_PROJECTION_CALLERS)


def test_platforms_share_the_manager_inventory_gate() -> None:
    observed = {
        path
        for path, tree in _modules()
        if any(
            isinstance(node, ast.Call)
            and (
                (isinstance(node.func, ast.Name) and node.func.id == "may_read_grant_inventory")
                or (
                    isinstance(node.func, ast.Attribute)
                    and node.func.attr == "may_read_grant_inventory"
                )
            )
            for node in ast.walk(tree)
        )
    }
    assert observed == PLATFORM_INVENTORY_GATES


def test_slack_github_home_fetches_agents_before_its_database_session() -> None:
    path = ROOT / "packages/adapters/slack/daimon/adapters/slack/agent_setup/actions.py"
    tree = ast.parse(path.read_text())
    home = next(
        node
        for node in tree.body
        if isinstance(node, ast.AsyncFunctionDef) and node.name == "github_home_view"
    )
    provider_calls = [
        node.lineno
        for node in ast.walk(home)
        if isinstance(node, ast.Call)
        and isinstance(node.func, ast.Name)
        and node.func.id == "list_agents_by_tenant"
    ]
    database_sessions = [
        node.lineno
        for node in ast.walk(home)
        if isinstance(node, ast.AsyncWith)
        and any(
            isinstance(item.context_expr, ast.Call)
            and isinstance(item.context_expr.func, ast.Attribute)
            and item.context_expr.func.attr == "sessionmaker"
            for item in node.items
        )
    ]
    assert len(provider_calls) == 1 and len(database_sessions) == 1
    assert provider_calls[0] < database_sessions[0]


def test_inventory_gate_requires_a_manager_when_a_person_is_present() -> None:
    assert may_read_grant_inventory(manages=True)
    assert not may_read_grant_inventory(manages=False)
    assert may_read_grant_inventory(manages=False, has_person=False)


def test_unknown_askers_have_one_reviewed_allow_list() -> None:
    observed: Counter[tuple[str, str]] = Counter()
    aliases: list[tuple[str, str]] = []
    for path, tree in _modules():
        observed.update({(path, name): count for name, count in _unknown_asker_uses(tree).items()})
        aliases.extend((path, alias) for alias in _aliased_unknown_asker_imports(tree))
    assert aliases == []
    assert observed == {key: count for key, (count, _reason) in UNKNOWN_ASKERS.items()}


def _unknown_asker_uses(tree: ast.Module) -> Counter[str]:
    return Counter(
        node.attr
        for node in ast.walk(tree)
        if isinstance(node, ast.Attribute)
        and (
            (isinstance(node.value, ast.Name) and node.value.id in {"AskerNotKnown", "NoPerson"})
            or (
                isinstance(node.value, ast.Attribute)
                and node.value.attr in {"AskerNotKnown", "NoPerson"}
            )
        )
    )


def _aliased_unknown_asker_imports(tree: ast.Module) -> list[str]:
    return [
        imported.asname
        for node in ast.walk(tree)
        if isinstance(node, ast.ImportFrom)
        for imported in node.names
        if imported.name in {"AskerNotKnown", "NoPerson"} and imported.asname is not None
    ]


def test_unknown_asker_contract_catches_module_attribute() -> None:
    tree = ast.parse("asker=github_access.AskerNotKnown.HEADLESS_SESSION")
    assert _unknown_asker_uses(tree) == {"HEADLESS_SESSION": 1}
    tree = ast.parse("asker=github_access.NoPerson.NO_ACCOUNT")
    assert _unknown_asker_uses(tree) == {"NO_ACCOUNT": 1}


def test_unknown_asker_contract_rejects_aliased_import() -> None:
    tree = ast.parse("from daimon.core.stores.github_access import AskerNotKnown as U")
    assert _aliased_unknown_asker_imports(tree) == ["U"]
    tree = ast.parse("from daimon.core.stores.github_access import NoPerson as U")
    assert _aliased_unknown_asker_imports(tree) == ["U"]
