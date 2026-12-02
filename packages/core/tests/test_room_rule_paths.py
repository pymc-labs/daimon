"""Every call that builds a session, or signs a provider turn's credential, passes the room
rule's GitHub answer (`daimon.core.outside_access`).

Found from the source, so a new path that builds a session without the answer fails here
instead of quietly getting the agent's repos. A call that has no room and no person, or that
never reaches GitHub, is listed with its reason. The behaviour tests for each path are beside
the code each path runs: `test_sessions.py` (a session built without GitHub),
`test_session_preparation.py` (chat, its tightening and the unknown answer),
`test_audience_gate.py` (routines), `test_connector_relay_parity.py` (provider turns) and
`tools/test_agent_chat.py` (agent chat).
"""

from __future__ import annotations

import ast
from pathlib import Path

_ROOT = Path(__file__).resolve().parents[3]

#: Called function -> the keyword that carries the answer.
CARRIERS: dict[str, str] = {
    "create_session": "github",
    "desired_snapshot_for": "without_github",
    "project_session_resources": "without_github",
    # A self-hosted harness turn: its connections and its credential.
    "build_turn_tools": "without_github",
    "mint_turn_mcp_authorization": "github_withheld",
}
#: A provider turn's credential (`surface="provider_turn"`) carries the answer as a claim.
MINT = "mint_agent_mcp_token"
MINT_KEYWORD = "github_withheld"
#: The headless runner, whose session it builds itself.
HEADLESS = "run_turn"

#: (path relative to packages/, called name) -> why it passes no answer.
ALLOWED: dict[tuple[str, str], str] = {
    (
        "core/daimon/core/turn/runtime_manifest.py",
        MINT,
    ): "a catalogue preview: listed and revoked before the turn, never given to a provider",
    (
        "core/daimon/core/agent_view.py",
        MINT,
    ): "the web page's own view of an agent's tools, not a turn",
    (
        "core/daimon/core/smoke.py",
        HEADLESS,
    ): "an operator's smoke run on a test agent: no room and no person",
}


def _source_files() -> list[Path]:
    packages = _ROOT / "packages"
    return [
        path
        for path in packages.rglob("*.py")
        if "/tests/" not in str(path) and "/daimon/" in str(path) and ".venv" not in path.parts
    ]


def _called(call: ast.Call) -> str:
    """The called name; a store's function of the same name (a web login's
    `sessions_store.create_session`) is another thing. `asyncio.to_thread(f, ...)` calls `f`."""
    func = call.func
    if (
        isinstance(func, ast.Attribute)
        and func.attr == "to_thread"
        and call.args
        and isinstance(call.args[0], ast.Name)
    ):
        return call.args[0].id
    if isinstance(func, ast.Attribute):
        return "" if ast.unparse(func.value).endswith("_store") else func.attr
    return getattr(func, "id", "")


def _imports_headless_run_turn(tree: ast.Module) -> bool:
    return any(
        isinstance(node, ast.ImportFrom)
        and node.module == "daimon.core.headless_runner"
        and any(alias.name == HEADLESS for alias in node.names)
        for node in ast.walk(tree)
    )


def _keywords(call: ast.Call) -> set[str]:
    return {keyword.arg for keyword in call.keywords if keyword.arg is not None}


def _missing() -> list[str]:
    missing: list[str] = []
    for path in _source_files():
        relative = str(path.relative_to(_ROOT / "packages"))
        tree = ast.parse(path.read_text(), filename=relative)
        headless = _imports_headless_run_turn(tree) or relative.endswith("fire/run.py")
        for call in (node for node in ast.walk(tree) if isinstance(node, ast.Call)):
            name = _called(call)
            keywords = _keywords(call)
            if name in CARRIERS:
                needed = CARRIERS[name]
            elif name == MINT and any(
                keyword.arg == "surface"
                and isinstance(keyword.value, ast.Constant)
                and keyword.value.value == "provider_turn"
                for keyword in call.keywords
            ):
                needed = MINT_KEYWORD
            elif name == HEADLESS and headless:
                needed = "github"
            else:
                continue
            if needed in keywords or (relative, name) in ALLOWED:
                continue
            missing.append(f"{relative}:{call.lineno} {name}(...) passes no {needed}=")
    return missing


def test_every_session_and_provider_turn_credential_gets_the_room_rules_answer() -> None:
    assert _missing() == []


def test_the_allow_list_names_only_calls_that_exist() -> None:
    for relative, name in ALLOWED:
        assert f"{name}(" in (_ROOT / "packages" / relative).read_text(), (relative, name)


#: Each sentence `docs/outside-people.md` says about repos -> the tests that prove it.
DOCS_CLAIMS: dict[str, tuple[str, ...]] = {
    "An agent in a contained room has no repos": (
        "packages/core/tests/test_sessions.py::"
        "test_a_session_the_room_rule_takes_github_from_has_no_github_by_any_route",
        "packages/core/tests/stores/test_agent_mcp_credentials.py::"
        "test_a_vault_mounted_without_github_gets_no_github_credential",
        "packages/adapters/mcp/tests/test_connector_relay_parity.py::"
        "test_a_turn_the_room_rule_took_github_from_reaches_no_github",
        "packages/core/tests/test_outside_access.py::test_mode_room_and_person_give_one_answer",
    ),
    "while its skills stay": (
        "packages/core/tests/test_sessions.py::"
        "test_a_session_the_room_rule_takes_github_from_has_no_github_by_any_route",
    ),
    "a conversation with repos waits": (
        "packages/core/tests/test_session_preparation.py::"
        "test_an_unknown_answer_keeps_a_session_with_github_until_the_person_starts_fresh",
        "packages/core/tests/test_github_fresh_start.py::"
        "test_a_press_starts_fresh_once_and_runs_the_refused_message_again",
    ),
    "can then use those repos through that agent": (
        "packages/core/tests/turn/test_admission_audience.py::"
        "test_the_rooms_approved_agent_keeps_github_and_no_other_agent_does",
        "packages/core/tests/test_outside_place.py::"
        "test_a_routine_or_agent_chat_of_the_rooms_approved_agent_keeps_github",
        "packages/core/tests/test_outside_access.py::"
        "test_the_rooms_approved_agent_keeps_github_whatever_the_room_and_person",
    ),
    "`set` lists the agent's repos and asks before it saves": (
        "packages/adapters/cli/tests/commands/test_channels_repo_agent.py::"
        "test_set_list_and_clear_an_approval",
    ),
    "and everyone there keeps the agent's repos": (
        "packages/core/tests/test_outside_access.py::test_mode_room_and_person_give_one_answer",
        "packages/core/tests/turn/test_admission_audience.py::"
        "test_the_github_answer_follows_the_room_and_the_person_and_is_logged_at_build",
    ),
    "Outside team rooms, a person with no internal role gets no repos": (
        "packages/core/tests/test_outside_access.py::test_mode_room_and_person_give_one_answer",
        "packages/core/tests/test_session_preparation.py::"
        "test_the_room_rule_taking_github_replaces_the_session_and_carries_nothing",
    ),
}


def test_every_docs_sentence_about_repos_names_a_test_that_exists() -> None:
    page = " ".join((_ROOT / "docs" / "outside-people.md").read_text().split())
    for claim, tests in DOCS_CLAIMS.items():
        assert claim in page, claim
        for node in tests:
            path, name = node.split("::")
            assert f"def {name}(" in (_ROOT / path).read_text(), node
