"""Turn-start inventory: new callers must declare whether a person chose the turn."""

from __future__ import annotations

import ast
from dataclasses import replace
from datetime import UTC, datetime
from decimal import Decimal
from pathlib import Path

import pytest
from daimon.core._models import ChannelConfig, FeatureValue
from daimon.core.access_policy import AgentRule, TenantAccessPolicy
from daimon.core.membership import CachedMembershipResolver, Membership
from daimon.core.roster import load_roster
from daimon.core.scope import DeploymentDefault
from daimon.core.spaces import from_yaml_spaces
from daimon.core.stores.answering import answering, current_answer_name
from daimon.core.stores.identity import get_or_create_platform_principal, mark_principal_foreign
from daimon.core.stores.workspace_members import upsert_member
from daimon.core.turn.admission import StandingRequest, admit
from daimon.core.turn_hold import RequesterOrg
from daimon.core.who_answers import NoAnswer, Person, Place
from daimon.testing.access_policy import seed_access_policy
from daimon.testing.builders import plain_turn_deps
from daimon.testing.factories import make_ledger_entry, make_tenant, make_tenant_config
from daimon.testing.ma_models import ma_agent, ma_environment
from mux.testing.drivers.anthropic.ma import MARouter, build_fake_anthropic
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

ROOT = Path(__file__).resolve().parents[3]


@pytest.mark.parametrize("kind", ["dm", "web", "mcp"])
async def test_unknown_person_in_a_private_place_is_not_an_internal_person(
    db_session: AsyncSession, kind: str
) -> None:
    tenant = await make_tenant(db_session, platform="discord")
    answer = await answering(
        db_session,
        tenant_id=tenant.id,
        place=Place(kind, "discord" if kind == "dm" else kind),
        person=Person(None, None),
        deployment_agent="room-agent",
    )
    assert answer == NoAnswer("not_known")


def test_only_the_answer_reader_builds_setup() -> None:
    """Keep every stored-row conversion in the reader, even for later callers."""
    constructors: set[str] = set()
    for path in (ROOT / "packages").rglob("*.py"):
        relative = path.relative_to(ROOT / "packages")
        if "tests" in relative.parts or relative.parts[0] == "testing":
            continue
        tree = ast.parse(path.read_text())
        names = {"Setup"} | {
            alias.asname or alias.name
            for node in ast.walk(tree)
            if isinstance(node, ast.ImportFrom) and node.module == "daimon.core.who_answers"
            for alias in node.names
            if alias.name == "Setup"
        }
        if any(
            isinstance(node, ast.Call) and isinstance(node.func, ast.Name) and node.func.id in names
            for node in ast.walk(tree)
        ):
            constructors.add(str(relative))
    assert constructors == {"core/daimon/core/stores/answering.py"}


# A person-turn caller delegates the answer to admission. A stored-turn caller
# names the agent of a routine, helper, workflow or agent chat instead.
PERSON = {
    ("adapters/discord/daimon/adapters/discord/bot.py", "_orchestrate_observed_guarded", "admit"),
    ("adapters/discord/daimon/adapters/discord/bot.py", "_run_continuation_turn_observed", "admit"),
    (
        "adapters/discord/daimon/adapters/discord/wizard_submit.py",
        "run_wizard_submit_turn_observed",
        "admit",
    ),
    (
        "adapters/discord/daimon/adapters/discord/commands/direct_messages.py",
        "_eligible",
        "admit_cold_dm",
    ),
    (
        "adapters/discord/daimon/adapters/discord/commands/direct_messages.py",
        "start_private_answer",
        "admit_cold_dm",
    ),
    ("adapters/discord/daimon/adapters/discord/commands/direct_messages.py", "dm", "admit"),
    ("adapters/slack/daimon/adapters/slack/app.py", "_run_thread_turn_observed_guarded", "admit"),
    ("adapters/slack/daimon/adapters/slack/app.py", "_run_continuation_turn_observed", "admit"),
    ("adapters/slack/daimon/adapters/slack/direct_messages.py", "handle_dm_command", "admit"),
    ("adapters/slack/daimon/adapters/slack/direct_messages.py", "_start_cold", "admit_cold_dm"),
    ("adapters/teams/daimon/adapters/teams/app.py", "_run_turn_observed_guarded", "admit"),
    ("adapters/web/daimon/adapters/web/turns.py", "_admitted", "admit"),
    ("core/daimon/core/direct_messages.py", "reply_to_dm_result", "admit"),
}

# Row 0: these calls deliberately run the named or saved agent, rather than
# selecting one for a fresh message from a person.
STORED = {
    ("core/daimon/core/agent_chat_turns.py", "_admit_as", "admit"): "agent chat names its agent",
    ("core/daimon/core/helpers.py", "_run", "admit_helper"): "helper names its agent",
    (
        "core/daimon/core/provider_routine.py",
        "admit_provider_routine",
        "admit",
    ): "routine stores its agent",
    ("core/daimon/core/direct_messages.py", "run_channel_timer", "admit"): "timer stores its agent",
    ("core/daimon/core/direct_messages.py", "_run_dm_fire", "admit"): "DM fire stores its agent",
    ("core/daimon/core/evals/runner/turns.py", "_turn", "admit"): "evaluation fixes its agent",
}

WRAPPERS = {
    ("core/daimon/core/direct_messages.py", "admit_cold_dm", "admit"),
    ("core/daimon/core/turn/admission.py", "admit_helper", "admit"),
}

# These families start work outside a direct call to turn.admission.admit.
# Each has a stored agent or does not start a person turn at all.
OTHER_STORED = {
    "core/daimon/core/fire/run.py": ("subject.agent_id", "routine fire uses its saved agent"),
    "adapters/scheduler/daimon/adapters/scheduler/workflows/lane_turn.py": (
        "admit_step",
        "workflow step uses its lane's saved agent",
    ),
    "adapters/cli/daimon/adapters/cli/commands/sessions.py": (
        "create",
        "session creation does not start a turn",
    ),
    "adapters/mcp/daimon/adapters/mcp/tools/agent_chat.py": (
        "register_agent_chat_tools",
        "agent chat runs the explicitly selected or bound agent",
    ),
    "adapters/mcp/daimon/adapters/mcp/tools/hub.py": (
        "register_hub_tools",
        "hub registration starts no turn",
    ),
    "adapters/web/daimon/adapters/web/chat.py": (
        "create_binding",
        "web chat creation binds its chosen agent before any turn",
    ),
    "adapters/web/daimon/adapters/web/pages.py": (
        "artifact_id",
        "a question on a page uses that page's agent",
    ),
    "core/daimon/core/github_reviews/runner.py": (
        "ReviewRunner",
        "review runner starts no turn through admission and picks no agent",
    ),
    "core/daimon/core/workflows/messages.py": (
        "record_message",
        "message trigger records an event; its workflow runs as the publisher's saved workflow",
    ),
}


def _admission_calls() -> dict[tuple[str, str, str], ast.Call]:
    found: dict[tuple[str, str, str], ast.Call] = {}
    for path in (ROOT / "packages").rglob("*.py"):
        relative = path.relative_to(ROOT / "packages")
        if (
            "tests" in relative.parts
            or relative.parts[0] == "testing"
            or "daimon" not in relative.parts
        ):
            continue
        source = path.read_text()
        if (
            "from daimon.core.turn.admission import" not in source
            and "from daimon.core.direct_messages import" not in source
            and str(relative) != "core/daimon/core/turn/admission.py"
        ):
            continue
        tree = ast.parse(source)
        imported = {
            alias.asname or alias.name
            for node in ast.walk(tree)
            if isinstance(node, ast.ImportFrom)
            and node.module in {"daimon.core.turn.admission", "daimon.core.direct_messages"}
            for alias in node.names
            if alias.name in {"admit", "admit_helper", "admit_cold_dm"}
        }
        if str(relative) == "core/daimon/core/turn/admission.py":
            imported.add("admit")

        def visit(
            node: ast.AST,
            function: str = "<module>",
            imported: set[str] = imported,
            relative: Path = relative,
        ) -> None:
            if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
                function = node.name
            if (
                isinstance(node, ast.Call)
                and isinstance(node.func, ast.Name)
                and node.func.id in imported
            ):
                key = (str(relative), function, node.func.id)
                assert key not in found, f"two turn starts in one family: {key}"
                found[key] = node
            for child in ast.iter_child_nodes(node):
                visit(child, function)

        visit(tree)
    return found


def test_every_turn_admission_caller_is_a_person_or_a_named_stored_turn() -> None:
    calls = _admission_calls()
    assert set(calls) == PERSON | set(STORED) | WRAPPERS
    for family, call in calls.items():
        if family[2] in {"admit", "admit_cold_dm"}:
            assert "event_role_ids" in {arg.arg for arg in call.keywords}, family
    for family in PERSON:
        call = calls[family]
        if family[2] == "admit":
            keywords = {arg.arg for arg in call.keywords}
            assert {"external_user_id", "requester_org", "channel_id"} <= keywords, family
            assert not {"own_agent_name", "own_agent_id", "personless_account_id"} & keywords, (
                family
            )
    wizard = calls[
        (
            "adapters/discord/daimon/adapters/discord/wizard_submit.py",
            "run_wizard_submit_turn_observed",
            "admit",
        )
    ]
    roles = next(arg.value for arg in wizard.keywords if arg.arg == "event_role_ids")
    assert "member_role_ids(author)" in ast.unparse(roles)
    for family, reason in STORED.items():
        assert reason and family in calls
    assert {
        arg.arg
        for arg in calls[("core/daimon/core/agent_chat_turns.py", "_admit_as", "admit")].keywords
    } >= {"own_agent_name", "own_agent_id"}
    assert "own_agent_name" in {
        arg.arg
        for arg in calls[
            ("core/daimon/core/provider_routine.py", "admit_provider_routine", "admit")
        ].keywords
    }
    assert "dm_agent_name" in {
        arg.arg
        for arg in calls[("core/daimon/core/direct_messages.py", "_run_dm_fire", "admit")].keywords
    }
    for relative, (marker, reason) in OTHER_STORED.items():
        assert reason and marker in (ROOT / "packages" / relative).read_text(), relative
    reviews = ast.parse(
        (ROOT / "packages" / "core/daimon/core/github_reviews/runner.py").read_text()
    )
    assert not {
        node.func.id
        for node in ast.walk(reviews)
        if isinstance(node, ast.Call) and isinstance(node.func, ast.Name)
    } & {"admit", "admit_helper", "pick_agent"}
    messages = ast.parse((ROOT / "packages/core/daimon/core/workflows/messages.py").read_text())
    assert not {
        node.func.id
        for node in ast.walk(messages)
        if isinstance(node, ast.Call) and isinstance(node.func, ast.Name)
    } & {"admit", "admit_helper", "pick_agent", "resolve_asking_person"}


# Every dynamic call is named so a newly added **kwargs cannot hide a missing
# required role argument. The first three forward calls from product ingress.
_DYNAMIC_ADMISSION_CALLS = {
    (
        "packages/adapters/slack/tests/test_continuity_copy.py",
        "admitted",
        "real_admit",
    ): "passes through the app's admission keywords",
    (
        "packages/adapters/slack/tests/test_shared_channels.py",
        "_spy",
        "admit",
    ): "records the app's admission keywords unchanged",
    (
        "packages/testing/tests/test_admission_evidence.py",
        "observed",
        "admit",
    ): "passes through the Discord ingress keywords",
    (
        "packages/core/tests/turn/test_admission.py",
        "test_a_budget_refusal_sends_the_notice_unless_the_tenant_opted_out",
        "admit",
    ): "the test's args contain event_role_ids",
    (
        "packages/core/tests/turn/test_admission.py",
        "test_admit_attributes_the_channel_and_a_dm_to_its_source",
        "admit",
    ): "the test's args contain event_role_ids",
    (
        "packages/core/tests/turn/test_admission.py",
        "test_admit_holds_an_isolated_teams_channel_to_its_own_agent",
        "admit",
    ): "the test's args contain event_role_ids",
    (
        "packages/core/tests/turn/test_agent_origin_admission.py",
        "test_real_admission_refuses_even_a_reader_accepting_the_native_component",
        "admit_impl",
    ): "the test's kwargs contain event_role_ids",
    (
        "packages/testing/tests/test_admission_evidence.py",
        "test_observer_preserves_real_acceptance_denial_and_warm_dispatch",
        "admit",
    ): "the test's kwargs contain event_role_ids",
}
_PLATFORM_FORWARDERS = frozenset(
    {
        ("packages/adapters/slack/tests/test_continuity_copy.py", "admitted", "real_admit"),
        ("packages/adapters/slack/tests/test_shared_channels.py", "_spy", "admit"),
        ("packages/testing/tests/test_admission_evidence.py", "observed", "admit"),
    }
)


def _role_argument_gaps(path: str, source: str) -> tuple[set[tuple[str, str, str]], set[str]]:
    tree = ast.parse(source)
    imported: set[str] = set()
    for node in ast.walk(tree):
        if not isinstance(node, ast.ImportFrom):
            continue
        if node.module == "daimon.core.turn.admission":
            imported.update(
                alias.asname or alias.name
                for alias in node.names
                if alias.name in {"admit", "admit_impl"}
            )
        elif node.module == "daimon.core.direct_messages":
            imported.update(
                alias.asname or alias.name for alias in node.names if alias.name == "admit_cold_dm"
            )
    if path == "packages/core/daimon/core/turn/admission.py":
        imported.add("admit_impl")
    forwarding: set[tuple[str, str, str]] = set()
    missing: set[str] = set()

    def visit(node: ast.AST, owner: ast.AST | None = None) -> None:
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
            owner = node
        if (
            isinstance(node, ast.Call)
            and isinstance(node.func, ast.Name)
            and node.func.id in imported
            and not any(keyword.arg == "event_role_ids" for keyword in node.keywords)
        ):
            key = (path, getattr(owner, "name", "<module>"), node.func.id)
            unpacked = any(keyword.arg is None for keyword in node.keywords)
            owner_source = ast.get_source_segment(source, owner) if owner is not None else ""
            if (
                unpacked
                and key in _DYNAMIC_ADMISSION_CALLS
                and (key in _PLATFORM_FORWARDERS or "event_role_ids" in (owner_source or ""))
            ):
                forwarding.add(key)
            else:
                missing.add(f"{path}:{node.lineno}:{node.func.id}")
        for child in ast.iter_child_nodes(node):
            visit(child, owner)

    visit(tree)
    return forwarding, missing


def test_every_direct_admission_call_passes_or_forwards_event_roles() -> None:
    """Include tests and fixtures, where type checking may miss an untyped call."""
    forwarding: set[tuple[str, str, str]] = set()
    missing: set[str] = set()
    for root in (ROOT / "packages", ROOT / "tests"):
        for path in root.rglob("*.py"):
            source = path.read_text()
            if (
                "daimon.core.turn.admission" not in source
                and "daimon.core.direct_messages" not in source
                and path != ROOT / "packages/core/daimon/core/turn/admission.py"
            ):
                continue
            found, gaps = _role_argument_gaps(path.relative_to(ROOT).as_posix(), source)
            forwarding.update(found)
            missing.update(gaps)
    assert forwarding == _DYNAMIC_ADMISSION_CALLS.keys()
    assert all(_DYNAMIC_ADMISSION_CALLS.values())
    assert not missing, f"admission calls without event roles: {sorted(missing)}"


@pytest.mark.parametrize(
    ("module", "name"),
    [
        ("daimon.core.turn.admission", "admit_impl"),
        ("daimon.core.turn.admission", "admit"),
        ("daimon.core.direct_messages", "admit_cold_dm"),
    ],
)
def test_direct_admission_scan_catches_a_new_missing_role_argument(module: str, name: str) -> None:
    source = f"from {module} import {name}\nasync def turn(deps):\n    await {name}(deps, origin='chat')\n"
    _, missing = _role_argument_gaps("synthetic.py", source)
    assert missing == {f"synthetic.py:3:{name}"}
    source = f"from {module} import {name}\nasync def turn(deps, kwargs):\n    await {name}(deps, **kwargs)\n"
    _, missing = _role_argument_gaps("synthetic.py", source)
    assert missing == {f"synthetic.py:3:{name}"}


def _unchecked_empty_role_arguments(source: str) -> list[int]:
    return [
        node.lineno
        for node in ast.walk(ast.parse(source))
        if isinstance(node, ast.keyword)
        and node.arg == "event_role_ids"
        and isinstance(node.value, ast.Tuple)
        and not node.value.elts
    ]


def test_no_answer_reader_treats_an_unchecked_role_list_as_verified_empty() -> None:
    for root in (ROOT / "packages/core/daimon/core", ROOT / "packages/adapters"):
        for path in root.rglob("*.py"):
            if "tests" in path.parts:
                continue
            assert not _unchecked_empty_role_arguments(path.read_text()), path
    assert _unchecked_empty_role_arguments("def bad():\n    answer(event_role_ids=())\n")


@pytest.mark.parametrize(
    "name,allowed", [("pick_agent", {"scope.py"}), ("resolve", {"dm_access.py"})]
)
def test_old_agent_selectors_have_only_their_documented_core_callers(
    name: str, allowed: set[str]
) -> None:
    module = "daimon.core.scope" if name == "pick_agent" else "daimon.core.dm_routing"
    callers: set[str] = set()
    for path in (ROOT / "packages" / "core" / "daimon" / "core").rglob("*.py"):
        source = path.read_text()
        if name not in source or (
            module not in source and not (name == "pick_agent" and path.name == "scope.py")
        ):
            continue
        tree = ast.parse(source)
        imported = {
            alias.asname or alias.name
            for node in ast.walk(tree)
            if isinstance(node, ast.ImportFrom) and node.module == module
            for alias in node.names
            if alias.name == name
        }
        if path.name == "scope.py" and name == "pick_agent":
            imported.add(name)
        if any(
            isinstance(node, ast.Call)
            and isinstance(node.func, ast.Name)
            and node.func.id in imported
            for node in ast.walk(tree)
        ):
            callers.add(path.name)
    assert callers == allowed


async def test_person_turn_admission_runs_the_space_agent_over_the_room_pin_from_real_rows(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
) -> None:
    """The admission chokepoint shared by PERSON runs the agent chosen for this writer."""
    tenant = await make_tenant(db_session, platform="discord", workspace_id="700000000000000001")
    room, role = "720000000000000001", "710000000000000001"
    db_session.add(ChannelConfig(tenant_id=tenant.id, channel_id=room, agent_name="room-agent"))
    await make_tenant_config(
        db_session, tenant=tenant, agent_name="room-agent", environment_name="default"
    )
    await make_ledger_entry(db_session, tenant=tenant, delta_usd=Decimal("10"))
    await seed_access_policy(
        db_session,
        tenant_id=tenant.id,
        policy=TenantAccessPolicy.model_validate(
            from_yaml_spaces(
                {"outside": {"rooms": [room], "guest_roles": [role], "agent": "space-agent"}}
            )
        ).model_copy(update={"internal_role_ids": ("710000000000000002",)}),
    )
    for key in ("spaces", "audience_hold"):
        db_session.add(
            FeatureValue(tenant_id=tenant.id, tier="workspace", key=key, value="on", surface="cli")
        )
    await upsert_member(
        db_session,
        tenant_id=tenant.id,
        platform_user_id="outside-user",
        is_admin=False,
        role_ids=(role,),
        now=datetime.now(UTC),
    )
    foreign_principal = await get_or_create_platform_principal(
        db_session, tenant_id=tenant.id, platform="discord", external_id="foreign-without-record"
    )
    await mark_principal_foreign(
        db_session, principal_id=foreign_principal.id, home_id="another-workspace"
    )
    await db_session.commit()
    router = MARouter()
    agents = [
        ma_agent(id=f"ag_{i}", name=name, tenant_id=tenant.id)
        for i, name in enumerate(("room-agent", "space-agent"), 1)
    ]
    router.add_agent_list(*agents)
    for agent in agents:
        router.add_agent(agent)
    environment = ma_environment(id="env_1", name="default", tenant_id=tenant.id)
    router.add_environment_list(environment)
    router.add_environment(environment)
    deps = plain_turn_deps(
        build_fake_anthropic(router.dispatch),
        db_session_factory,
        deployment_default=DeploymentDefault(agent_name="room-agent", environment_name="default"),
        defaults_root=tmp_path,
    )
    result = await admit(
        deps,
        event_role_ids=None,
        tenant_id=tenant.id,
        platform="discord",
        external_user_id="outside-user",
        channel_id=room,
        thread_id="730000000000000001",
        now=datetime.now(UTC),
        role_ids=(role,),
        requester_org=RequesterOrg.OUTSIDER,
        origin="chat",
    )
    assert result.agent.name == "space-agent"
    assert result.config.agent_name == "space-agent"
    unmirrored = await admit(
        deps,
        event_role_ids=(role,),
        tenant_id=tenant.id,
        platform="discord",
        external_user_id="new-outside-user",
        channel_id=room,
        thread_id="730000000000000002",
        now=datetime.now(UTC),
        requester_org=RequesterOrg.OUTSIDER,
        standing=StandingRequest(event_role_ids=(role,)),
        verified_membership=True,
        origin="chat",
    )
    assert unmirrored.agent.name == "space-agent", "live event roles work before membership sync"

    from daimon.core.agent_details import GitHubDeploymentFacts
    from daimon.core.here_card import load_here_card

    async with db_session_factory() as session:
        cards = [
            await load_here_card(
                session,
                deps.anthropic,
                tenant_id=tenant.id,
                platform="discord",
                channel_id=room,
                thread_id=None,
                default=deps.deployment_default,
                github=GitHubDeploymentFacts(app_configured=False),
                public_mcp_url=None,
                is_admin=False,
                caller_account_id=None,
                requester_id=user_id,
                event_role_ids=role_ids,
                records=db_session_factory,
            )
            for user_id, role_ids in (
                ("new-outside-user", (role,)),
                ("staff-user", ("710000000000000002",)),
            )
        ]
    assert [card.agent_name for card in cards] == ["space-agent", "room-agent"]
    assert all(card.agent_name in card.text for card in cards if card.agent_name)

    async def fetched(tenant_id, workspace_id, user_id):
        assert (tenant_id, workspace_id) == (tenant.id, tenant.external_id)
        assert user_id in {"fresh-outside-user", "fetched-outside-user", "foreign-without-record"}
        return Membership(is_member=True, role_ids=(role,))

    fetched_roles = await admit(
        replace(deps, membership_resolver=CachedMembershipResolver(fetched)),
        event_role_ids=(),
        tenant_id=tenant.id,
        platform="discord",
        external_user_id="fresh-outside-user",
        channel_id=room,
        thread_id="730000000000000004",
        now=datetime.now(UTC),
        requester_org=RequesterOrg.OUTSIDER,
        standing=StandingRequest(()),
        origin="chat",
    )
    assert fetched_roles.agent.name == "room-agent", "empty event roles outrank a later fetch"
    fetched_without_event = await admit(
        replace(deps, membership_resolver=CachedMembershipResolver(fetched)),
        event_role_ids=None,
        tenant_id=tenant.id,
        platform="discord",
        external_user_id="fetched-outside-user",
        channel_id=room,
        thread_id="730000000000000007",
        now=datetime.now(UTC),
        requester_org=RequesterOrg.OUTSIDER,
        origin="chat",
    )
    assert fetched_without_event.agent.name == "space-agent", (
        "the standing's fresh fetch supplies the answer when no event roles were given"
    )
    foreign_without_record = await admit(
        replace(deps, membership_resolver=CachedMembershipResolver(fetched)),
        event_role_ids=None,
        tenant_id=tenant.id,
        platform="discord",
        external_user_id="foreign-without-record",
        channel_id=room,
        thread_id="730000000000000008",
        now=datetime.now(UTC),
        requester_org=RequesterOrg.OUTSIDER,
        standing=StandingRequest(None),
        origin="chat",
    )
    assert foreign_without_record.agent.name == "space-agent"
    removed_role = await admit(
        deps,
        event_role_ids=(),
        tenant_id=tenant.id,
        platform="discord",
        external_user_id="outside-user",
        channel_id=room,
        thread_id="730000000000000005",
        now=datetime.now(UTC),
        role_ids=(role,),
        requester_org=RequesterOrg.OUTSIDER,
        standing=StandingRequest(()),
        verified_membership=True,
        origin="chat",
    )
    assert removed_role.agent.name == "room-agent", "empty live roles outrank the old mirror"

    async def fetched_mixed(tenant_id, workspace_id, user_id):
        assert user_id == "mixed-role-user"
        return Membership(is_member=True, role_ids=(role, "710000000000000002"))

    mixed = await admit(
        replace(deps, membership_resolver=CachedMembershipResolver(fetched_mixed)),
        event_role_ids=(),
        tenant_id=tenant.id,
        platform="discord",
        external_user_id="mixed-role-user",
        channel_id=room,
        thread_id="730000000000000006",
        now=datetime.now(UTC),
        requester_org=RequesterOrg.OUTSIDER,
        standing=StandingRequest(()),
        origin="chat",
    )
    assert mixed.agent.name == "room-agent", "empty event roles outrank cached mixed roles"
    assert (
        await current_answer_name(
            db_session_factory,
            tenant_id=tenant.id,
            platform="discord",
            channel_id=room,
            thread_id="730000000000000002",
            user_id="new-outside-user",
            default=deps.deployment_default,
            event_role_ids=(role,),
        )
        == "space-agent"
    )
    async with db_session_factory() as session:
        roster = await load_roster(
            session,
            deps.anthropic,
            tenant_id=tenant.id,
            platform="discord",
            channel_id=room,
            thread_id="730000000000000002",
            default=deps.deployment_default,
            requester_id="new-outside-user",
            event_role_ids=(role,),
        )
    assert roster.answering is not None and roster.answering.name == "space-agent"
    stored = await admit(
        deps,
        event_role_ids=None,
        tenant_id=tenant.id,
        platform="discord",
        external_user_id="outside-user",
        channel_id=room,
        now=datetime.now(UTC),
        role_ids=(role,),
        requester_org=RequesterOrg.OUTSIDER,
        origin="agent_chat",
        attended=False,
        own_agent_name="room-agent",
    )
    assert stored.agent.name == "room-agent", "row 0 runs the explicitly stored agent"
    assert stored.config.answer_source == "explicit"
    from daimon.core.rule_views import is_thread_turn_refused

    for with_agent_rule in (False, True):
        if with_agent_rule:
            await seed_access_policy(
                db_session,
                tenant_id=tenant.id,
                policy=TenantAccessPolicy.model_validate(
                    from_yaml_spaces(
                        {
                            "outside": {
                                "rooms": [room],
                                "guest_roles": [role],
                                "agent": "space-agent",
                            }
                        }
                    )
                ).model_copy(
                    update={
                        "internal_role_ids": ("710000000000000002",),
                        "agent_rules": {"room-agent": AgentRule(invoker_role_ids=(role,))},
                    }
                ),
            )
            await db_session.commit()
        assert await is_thread_turn_refused(
            db_session_factory,
            deps.anthropic,
            tenant_id=tenant.id,
            platform="discord",
            channel_id=room,
            thread_id="730000000000000008",
            default=deps.deployment_default,
            caller_id="unresolved-user",
        ), "unknown role-based answers skip automatic participation with or without agent rules"


async def test_unmirrored_person_keeps_room_commands_and_auto_reply_without_a_role_agent(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """An unknown membership row cannot hide the room's ordinary answer."""
    from daimon.core.rule_views import is_thread_turn_refused

    tenant = await make_tenant(db_session, platform="discord", workspace_id="700000000000000003")
    room = "720000000000000003"
    await seed_access_policy(
        db_session,
        tenant_id=tenant.id,
        policy=TenantAccessPolicy(internal_role_ids=("710000000000000002",)),
    )
    db_session.add(
        FeatureValue(
            tenant_id=tenant.id, tier="workspace", key="audience_hold", value="on", surface="cli"
        )
    )
    await db_session.commit()
    agent = ma_agent(id="ag_room", name="room-agent", tenant_id=tenant.id)
    router = MARouter()
    router.add_agent_list(agent)
    router.add_agent(agent)
    default = DeploymentDefault(agent_name="room-agent")
    anthropic = build_fake_anthropic(router.dispatch)
    assert (
        await current_answer_name(
            db_session_factory,
            tenant_id=tenant.id,
            platform="discord",
            channel_id=room,
            thread_id="730000000000000003",
            user_id="new-member",
            default=default,
        )
        == "room-agent"
    )
    async with db_session_factory() as session:
        roster = await load_roster(
            session,
            anthropic,
            tenant_id=tenant.id,
            platform="discord",
            channel_id=room,
            thread_id="730000000000000003",
            default=default,
            requester_id="new-member",
        )
    assert roster.answering is not None and roster.answering.name == "room-agent"
    assert not await is_thread_turn_refused(
        db_session_factory,
        anthropic,
        tenant_id=tenant.id,
        platform="discord",
        channel_id=room,
        thread_id="730000000000000003",
        default=default,
        caller_id="new-member",
    )
