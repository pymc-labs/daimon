"""What a live MA session is running, reduced to two comparable fingerprints.

Every SDK object here is constructed inline with the real constructor: when the
SDK adds a required field these break, which is the point — a snapshot that
silently stopped covering a field would read as "no configuration change" and
keep a caller on a stale session forever.
"""

from __future__ import annotations

import json
import uuid
from datetime import UTC, datetime, timedelta
from functools import partial
from typing import Literal

import pytest
from anthropic.types.beta import (
    BetaManagedAgentsAgent,
    BetaManagedAgentsSession,
    BetaManagedAgentsSessionAgent,
)
from anthropic.types.beta.beta_managed_agents_anthropic_skill import BetaManagedAgentsAnthropicSkill
from anthropic.types.beta.beta_managed_agents_branch_checkout import (
    BetaManagedAgentsBranchCheckout,
)
from anthropic.types.beta.beta_managed_agents_custom_skill import BetaManagedAgentsCustomSkill
from anthropic.types.beta.beta_managed_agents_custom_tool import BetaManagedAgentsCustomTool
from anthropic.types.beta.beta_managed_agents_custom_tool_input_schema import (
    BetaManagedAgentsCustomToolInputSchema,
)
from anthropic.types.beta.beta_managed_agents_mcp_server_url_definition import (
    BetaManagedAgentsMCPServerURLDefinition,
)
from anthropic.types.beta.beta_managed_agents_model_config import BetaManagedAgentsModelConfig
from anthropic.types.beta.beta_managed_agents_session_stats import BetaManagedAgentsSessionStats
from anthropic.types.beta.beta_managed_agents_session_usage import BetaManagedAgentsSessionUsage
from anthropic.types.beta.sessions.beta_managed_agents_file_resource import (
    BetaManagedAgentsFileResource,
)
from anthropic.types.beta.sessions.beta_managed_agents_github_repository_resource import (
    BetaManagedAgentsGitHubRepositoryResource,
)
from anthropic.types.beta.sessions.beta_managed_agents_memory_store_resource import (
    BetaManagedAgentsMemoryStoreResource,
)
from daimon.core.credential_env import assemble_env_bytes
from daimon.core.mcp_server_url import (
    GITHUB_COPILOT_MCP_URL,
    github_router_url,
    session_mcp_url,
)
from daimon.core.session_compat import identity_change_reasons, valid_unavailable_repo_urls
from daimon.core.session_snapshot import (
    MA_METADATA_KEY_GITHUB_TRANSPORT,
    SessionSnapshot,
    desired_snapshot,
    fingerprint_identity,
    fingerprint_mutable,
    hash_env_bytes,
    hash_mcp_servers,
    hash_skills,
    hash_system,
    hash_tools,
    refreshed_unavailable_state,
    session_mcp_servers,
    session_skills,
    snapshot_from_created_session,
    snapshot_from_retrieved_session,
)
from daimon.core.stores.domain import AgentFileRow
from daimon.core.tool_safety import OPEN_TOOL_SAFETY, ToolSafetyPolicy
from pydantic import ValidationError

_snapshot_from_created_session = partial(
    snapshot_from_created_session, env_sha256=None, env_file_id=None
)


_desired_snapshot = partial(
    desired_snapshot,
    environment_id="env_science",
    repo_url=None,
    repo_branch=None,
    tool_safety=OPEN_TOOL_SAFETY,
)


_NOW = datetime(2026, 9, 13, 12, 0, tzinfo=UTC)


def _agent(
    *,
    model_id: str = "claude-sonnet-5",
    system: str | None = "be useful",
) -> BetaManagedAgentsAgent:
    """The one shared piece: an agent with nothing configured but model + prompt.

    Tests that care about skills/tools/mcp_servers build their own agent inline
    so the thing under test is visible at its call site.
    """
    return BetaManagedAgentsAgent(
        id="agent_research",
        archived_at=None,
        created_at=_NOW,
        description=None,
        mcp_servers=[],
        metadata={},
        model=BetaManagedAgentsModelConfig(id=model_id),
        name="research-bot",
        skills=[],
        system=system,
        tools=[],
        type="agent",
        updated_at=_NOW,
        version=3,
    )


def test_a_session_recorded_with_offers_of_a_data_server_still_reads() -> None:
    """The release before connections recorded which reads it had offered a session."""
    snapshot = _desired_snapshot(
        agent=_agent(),
        hidden_mcp_server_names=frozenset(),
        env_sha256=None,
        memory_store_id=None,
        vault_id=None,
    )
    offered = [["tools", "declaration-digest", snapshot.mcp_servers_sha256]]
    stored = snapshot.model_dump(mode="json") | {"receiver_offered": offered}
    assert SessionSnapshot.model_validate(stored) == snapshot


def test_fingerprints_are_identical_when_the_same_configuration_is_rebuilt() -> None:
    first = _desired_snapshot(
        _agent(),
        hidden_mcp_server_names=frozenset(),
        env_sha256="abc",
        memory_store_id="memstore_1",
        vault_id="vault_1",
    )
    second = _desired_snapshot(
        _agent(),
        hidden_mcp_server_names=frozenset(),
        env_sha256="abc",
        memory_store_id="memstore_1",
        vault_id="vault_1",
    )

    assert fingerprint_identity(first) == fingerprint_identity(second), (
        "the same configuration must fingerprint the same, or every bind replaces the session"
    )
    assert fingerprint_mutable(first) == fingerprint_mutable(second), (
        "the same mutable axis must fingerprint the same across rebuilds"
    )


def test_skills_hash_is_unchanged_when_the_skill_list_is_reordered() -> None:
    pdf = BetaManagedAgentsAnthropicSkill(skill_id="skill_pdf", type="anthropic", version="1")
    xlsx = BetaManagedAgentsAnthropicSkill(skill_id="skill_xlsx", type="anthropic", version="2")

    assert hash_skills([pdf, xlsx]) == hash_skills([xlsx, pdf]), (
        "reordering a skill list is not a configuration change"
    )


def test_tools_and_mcp_server_hashes_are_unchanged_when_their_lists_are_reordered() -> None:
    search = BetaManagedAgentsCustomTool(
        description="search the corpus",
        input_schema=BetaManagedAgentsCustomToolInputSchema(type="object"),
        name="search",
        type="custom",
    )
    summarize = BetaManagedAgentsCustomTool(
        description="summarize a document",
        input_schema=BetaManagedAgentsCustomToolInputSchema(type="object"),
        name="summarize",
        type="custom",
    )
    linear = BetaManagedAgentsMCPServerURLDefinition(
        name="linear", type="url", url="https://mcp.example/linear"
    )
    notion = BetaManagedAgentsMCPServerURLDefinition(
        name="notion", type="url", url="https://mcp.example/notion"
    )

    assert hash_tools([search, summarize]) == hash_tools([summarize, search]), (
        "reordering a tool list is not a configuration change"
    )
    assert hash_mcp_servers([linear, notion]) == hash_mcp_servers([notion, linear]), (
        "reordering an mcp_servers list is not a configuration change"
    )


def test_changing_one_tool_changes_the_tools_hash() -> None:
    original = BetaManagedAgentsCustomTool(
        description="search the corpus",
        input_schema=BetaManagedAgentsCustomToolInputSchema(type="object"),
        name="search",
        type="custom",
    )
    reworded = BetaManagedAgentsCustomTool(
        description="search the corpus, including drafts",
        input_schema=BetaManagedAgentsCustomToolInputSchema(type="object"),
        name="search",
        type="custom",
    )

    assert hash_tools([original]) != hash_tools([reworded]), (
        "an edited tool definition must read as a change, or it never reaches the session"
    )


def test_custom_tool_reported_default_policy_does_not_change_the_tools_hash() -> None:
    tool = {
        "description": "search the corpus",
        "input_schema": {"type": "object"},
        "name": "search",
        "type": "custom",
    }
    omitted = BetaManagedAgentsCustomTool.model_validate(tool)
    reported_default = BetaManagedAgentsCustomTool.model_validate(
        {**tool, "permission_policy": {"type": "always_allow"}}
    )
    null_policy = BetaManagedAgentsCustomTool.model_validate({**tool, "permission_policy": None})
    assert hash_tools([omitted]) == hash_tools([reported_default])
    assert hash_tools([null_policy]) == hash_tools([omitted]) == hash_tools([reported_default])

    for policy in ("always_ask", "auto"):
        restricted = BetaManagedAgentsCustomTool.model_validate(
            {**tool, "permission_policy": {"type": policy}}
        )
        assert hash_tools([omitted]) != hash_tools([restricted])

    changed = BetaManagedAgentsCustomTool.model_validate(
        {**tool, "description": "search the corpus, including drafts"}
    )
    assert hash_tools([reported_default]) != hash_tools([changed])


def test_env_hash_matches_the_bytes_the_credential_assembler_produces() -> None:
    tenant_id = uuid.uuid4()
    agent_id = uuid.uuid4()
    rows = [
        AgentFileRow(
            tenant_id=tenant_id,
            agent_id=agent_id,
            key="OPENAI_API_KEY",
            content="sk-test",
            created_at=_NOW,
            updated_at=_NOW,
        ),
        AgentFileRow(
            tenant_id=tenant_id,
            agent_id=agent_id,
            key="TOGGL_TOKEN",
            content="tok",
            created_at=_NOW,
            updated_at=_NOW,
        ),
    ]

    snapshot = _desired_snapshot(
        _agent(),
        hidden_mcp_server_names=frozenset(),
        env_sha256=hash_env_bytes(assemble_env_bytes(rows, github="keep")),
        memory_store_id=None,
        vault_id=None,
    )

    assert snapshot.env_sha256 == hash_env_bytes(assemble_env_bytes(rows, github="keep")), (
        "the env hash must be over exactly the bytes that get mounted, not a derived form"
    )
    assert snapshot.env_sha256 != hash_env_bytes(assemble_env_bytes(rows[:1], github="keep")), (
        "removing a key must change the env hash, or a key removal never reaches the session"
    )


def test_absent_system_prompt_hashes_differently_from_an_empty_one() -> None:
    assert hash_system(None) is None, "no system prompt has no hash, it is not a hash of nothing"
    assert hash_system("") is not None, "an empty prompt is a prompt and must hash"

    absent = fingerprint_identity(
        _desired_snapshot(
            _agent(system=None),
            hidden_mcp_server_names=frozenset(),
            env_sha256=None,
            memory_store_id=None,
            vault_id=None,
        )
    )
    empty = fingerprint_identity(
        _desired_snapshot(
            _agent(system=""),
            hidden_mcp_server_names=frozenset(),
            env_sha256=None,
            memory_store_id=None,
            vault_id=None,
        )
    )

    assert absent != empty, "clearing a system prompt must be visible as a configuration change"


def test_snapshot_from_created_session_captures_every_resource_handle() -> None:
    session = BetaManagedAgentsSession(
        id="sess_abc",
        agent=BetaManagedAgentsSessionAgent(
            id="agent_research",
            description=None,
            mcp_servers=[
                BetaManagedAgentsMCPServerURLDefinition(
                    name="linear", type="url", url="https://mcp.example/linear"
                )
            ],
            model=BetaManagedAgentsModelConfig(id="claude-sonnet-5"),
            name="research-bot",
            skills=[
                BetaManagedAgentsAnthropicSkill(skill_id="skill_pdf", type="anthropic", version="1")
            ],
            system="be useful",
            tools=[],
            type="agent",
            version=3,
        ),
        archived_at=None,
        created_at=_NOW,
        environment_id="env_science",
        metadata={"daimon_tenant": "t"},
        outcome_evaluations=[],
        resources=[
            BetaManagedAgentsFileResource(
                id="res_env",
                created_at=_NOW,
                file_id="file_env",
                mount_path="/mnt/session/uploads/.env",
                type="file",
                updated_at=_NOW,
            ),
            BetaManagedAgentsGitHubRepositoryResource(
                id="res_repo",
                created_at=_NOW,
                mount_path="/mnt/session/repo",
                type="github_repository",
                updated_at=_NOW,
                url="https://github.com/example/widgets",
                checkout=BetaManagedAgentsBranchCheckout(name="feat/thing", type="branch"),
            ),
            BetaManagedAgentsMemoryStoreResource(
                memory_store_id="memstore_7",
                type="memory_store",
                access="read_write",
                mount_path="/mnt/memory/research-bot",
            ),
        ],
        stats=BetaManagedAgentsSessionStats(),
        status="idle",
        title=None,
        type="session",
        updated_at=_NOW,
        usage=BetaManagedAgentsSessionUsage(),
        vault_ids=["vault_9"],
    )

    snapshot = snapshot_from_created_session(
        session,
        env_sha256="env-hash",
        env_file_id="file_env",
        repo_token_issued_at=1789000000,
        vault_id=None,
        sent_skills=session.agent.skills,
    )

    assert snapshot.env_resource_id == "res_env", "the .env resource id is the handle to replace it"
    assert snapshot.env_file_id == "file_env", "the uploaded file id must be recorded"
    assert snapshot.repo_resource_id == "res_repo", (
        "the repo resource id is the token-rotation handle"
    )
    assert snapshot.repo_url is None, "App sessions record repositories as a set"
    assert snapshot.repo_urls == ("https://github.com/example/widgets",)
    assert snapshot.repo_branch is None, "App sessions do not pin a legacy branch"
    assert snapshot.repo_mount_path == "/mnt/session/repo", "the repo mount path must be recorded"
    assert snapshot.memory_store_id == "memstore_7", "the mounted memory store must be recorded"
    assert snapshot.vault_id == "vault_9", "an unspecified vault falls back to the session's own"
    assert snapshot.environment_id == "env_science", "the environment is frozen at create time"
    assert snapshot.agent_version == 3, "the agent version is kept for diagnostics"
    assert snapshot.agent_name == "research-bot", "the agent name is kept for diagnostics"
    backfilled = snapshot_from_retrieved_session(session)
    assert backfilled.github_mode == "app"
    assert "github_mode" not in identity_change_reasons(backfilled, snapshot)


@pytest.mark.parametrize("has_declared_receiver", [False, True])
def test_snapshot_survives_a_json_round_trip(has_declared_receiver: bool) -> None:
    snapshot = _desired_snapshot(
        _agent(),
        hidden_mcp_server_names=frozenset(),
        env_sha256="env-hash",
        repo_url="https://github.com/example/widgets",
        repo_branch="main",
        memory_store_id="memstore_7",
        vault_id="vault_9",
        env_file_id="file_env",
        repo_mount_path="/mnt/session/repo",
        repo_token_issued_at=1789000000,
    )

    snapshot = SessionSnapshot.model_validate(
        {**snapshot.model_dump(), "has_declared_receiver": has_declared_receiver}
    )
    stored = snapshot.model_dump_json()
    assert ("has_declared_receiver" in json.loads(stored)) == has_declared_receiver
    restored = SessionSnapshot.model_validate_json(stored)
    assert restored.has_declared_receiver is has_declared_receiver

    assert restored == snapshot, "a snapshot must survive the JSONB round trip unchanged"
    assert restored.schema_version == 1, "the schema version must round-trip for future migrations"
    assert fingerprint_identity(restored) == fingerprint_identity(snapshot), (
        "fingerprints computed after a round trip must match, or reload looks like a change"
    )


@pytest.fixture
def door_slot() -> dict[str, object]:
    return {
        "name": "item-a",
        "digest": "digest-1",
        "local_url": "https://example.org/item-a",
        "channel_scoped": False,
        "credential_id": "cred-1",
        "first_jti": str(uuid.UUID(int=1)),
    }


@pytest.fixture
def door_slots(door_slot: dict[str, object]) -> list[dict[str, object]]:
    return [
        door_slot,
        {
            **door_slot,
            "name": "item b",
            "local_url": "https://example.org/item-b",
            "channel_scoped": True,
            "credential_id": "cred-2",
            "first_jti": str(uuid.UUID(int=2)),
        },
    ]


def _receiver_snapshot_fields() -> dict[str, object]:
    return {
        **_STORED_BEFORE_ROUTING,
        "vault_id": "vault-1",
        "chat_session_id": str(uuid.UUID(int=3)),
    }


def test_door_mount_round_trips_as_creation_facts_only(door_slots: list[dict[str, object]]) -> None:
    mount = {"relay_vault_id": "vault-2", "slots": door_slots}
    ordinary = _receiver_snapshot_fields()
    legacy_names = [door_slots[0]["name"]]
    snapshot = SessionSnapshot.model_validate(
        {
            **ordinary,
            "door_mount": {**mount, "execution_vault_id": None},
            "legacy_receiver_names": legacy_names,
        }
    )
    serialized = snapshot.model_dump_json()
    assert json.loads(serialized) == {
        **ordinary,
        "door_mount": mount,
        "legacy_receiver_names": legacy_names,
    }
    restored = SessionSnapshot.model_validate_json(serialized)
    assert restored.door_mount is not None, "the reader must retain the mount"
    assert restored.door_mount.receiver_urls == (
        "https://example.org/item-a",
        "https://example.org/item-b",
    ), "the receiver addresses retain their installation order"
    with pytest.raises(ValidationError, match="frozen_instance"):
        restored.door_mount.relay_vault_id = "vault-4"
    with pytest.raises(ValidationError, match="frozen_instance"):
        restored.door_mount.slots[0].local_url = "https://example.org/item-c"
    assert restored.receiver_bindings == ()
    unmounted = SessionSnapshot.model_validate(ordinary)
    assert fingerprint_identity(restored) == fingerprint_identity(unmounted), "same identity"
    assert fingerprint_mutable(restored) == fingerprint_mutable(unmounted), "same mutable state"


def test_identity_fingerprint_ignores_handles_and_diagnostics() -> None:
    base = _desired_snapshot(
        _agent(),
        hidden_mcp_server_names=frozenset(),
        env_sha256="env-hash",
        repo_url="https://github.com/example/widgets",
        repo_branch="main",
        memory_store_id="memstore_7",
        vault_id="vault_9",
    )
    rehandled = base.model_copy(
        update={
            "env_file_id": "file_rotated",
            "env_resource_id": "res_rotated",
            "repo_resource_id": "res_repo_2",
            "repo_token_issued_at": 1789999999,
            "agent_version": 99,
            "agent_name": "research-bot-renamed",
        }
    )

    assert fingerprint_identity(rehandled) == fingerprint_identity(base), (
        "rotating a handle or bumping the agent version is not a configuration change"
    )
    assert fingerprint_mutable(rehandled) == fingerprint_mutable(base), (
        "handles are excluded from the mutable axis too"
    )


def test_a_model_change_moves_only_the_identity_fingerprint() -> None:
    haiku = _desired_snapshot(
        _agent(model_id="claude-haiku-4-5"),
        hidden_mcp_server_names=frozenset(),
        env_sha256="env-hash",
        memory_store_id=None,
        vault_id=None,
    )
    sonnet = _desired_snapshot(
        _agent(model_id="claude-sonnet-5"),
        hidden_mcp_server_names=frozenset(),
        env_sha256="env-hash",
        memory_store_id=None,
        vault_id=None,
    )

    assert fingerprint_identity(haiku) != fingerprint_identity(sonnet), (
        "a model change can only be applied by replacing the session"
    )
    assert fingerprint_mutable(haiku) == fingerprint_mutable(sonnet), (
        "a model change must not masquerade as an in-place refresh"
    )


def test_an_env_change_moves_only_the_mutable_fingerprint() -> None:
    before = _desired_snapshot(
        _agent(),
        hidden_mcp_server_names=frozenset(),
        env_sha256="hash-before",
        memory_store_id=None,
        vault_id=None,
    )
    after = _desired_snapshot(
        _agent(),
        hidden_mcp_server_names=frozenset(),
        env_sha256="hash-after",
        memory_store_id=None,
        vault_id=None,
    )

    assert fingerprint_mutable(before) != fingerprint_mutable(after), (
        "a new key must read as a mutable change so the live session gets it"
    )
    assert fingerprint_identity(before) == fingerprint_identity(after), (
        "a key change must never force a replacement"
    )


def test_a_hidden_server_is_not_in_the_desired_mutable_fingerprint() -> None:
    """The no-churn property: a session created without a personally-connected
    server must read as up to date on the next turn. Hash the agent's own list
    and every turn would diff, push the server back on, and hand the caller a
    server they cannot authenticate."""
    personal = BetaManagedAgentsMCPServerURLDefinition(
        name="docs", type="url", url="https://mcp.example.com/docs"
    )
    daimon = BetaManagedAgentsMCPServerURLDefinition(
        name="daimon-mcp", type="url", url="https://mcp.example/daimon"
    )
    agent = BetaManagedAgentsAgent(
        id="agent_research",
        archived_at=None,
        created_at=_NOW,
        description=None,
        mcp_servers=[personal, daimon],
        metadata={},
        model=BetaManagedAgentsModelConfig(id="claude-sonnet-5"),
        name="research-bot",
        skills=[],
        system="be useful",
        tools=[],
        type="agent",
        updated_at=_NOW,
        version=1,
    )

    filtered = _desired_snapshot(
        agent,
        hidden_mcp_server_names=frozenset({"docs"}),
        env_sha256=None,
        memory_store_id=None,
        vault_id=None,
    )

    assert filtered.mcp_servers_sha256 == hash_mcp_servers([daimon]), (
        "the desired snapshot describes the session this caller would get"
    )
    assert filtered.mcp_servers_sha256 != hash_mcp_servers([personal, daimon]), (
        "hashing the agent's own list is exactly the drift loop this prevents"
    )


def test_read_only_policy_without_a_memory_store_does_not_create_phantom_drift() -> None:
    desired = _desired_snapshot(
        _agent(),
        hidden_mcp_server_names=frozenset(),
        env_sha256=None,
        memory_store_id=None,
        memory_read_only=True,
        vault_id=None,
    )
    absent_mount = desired.model_copy(update={"memory_read_only": False})
    assert fingerprint_identity(desired) == fingerprint_identity(absent_mount)


def _skilled_agent(*skills: BetaManagedAgentsCustomSkill) -> BetaManagedAgentsAgent:
    return _agent().model_copy(update={"skills": list(skills)})


def _created_echoing(
    agent: BetaManagedAgentsAgent, *echoed: BetaManagedAgentsCustomSkill
) -> BetaManagedAgentsSession:
    """A just-created session whose agent reports `echoed`, the versions MA resolved."""
    return BetaManagedAgentsSession(
        id="sess_pinned",
        agent=BetaManagedAgentsSessionAgent(
            id=agent.id,
            description=None,
            mcp_servers=[],
            model=agent.model,
            name=agent.name,
            skills=list(echoed),
            system=agent.system,
            tools=[],
            type="agent",
            version=agent.version,
        ),
        archived_at=None,
        created_at=_NOW,
        environment_id="env_science",
        metadata={},
        outcome_evaluations=[],
        resources=[],
        stats=BetaManagedAgentsSessionStats(),
        status="idle",
        title=None,
        type="session",
        updated_at=_NOW,
        usage=BetaManagedAgentsSessionUsage(),
        vault_ids=[],
    )


def _desired_for(agent: BetaManagedAgentsAgent) -> SessionSnapshot:
    return _desired_snapshot(
        agent,
        hidden_mcp_server_names=frozenset(),
        env_sha256=None,
        memory_store_id=None,
        vault_id=None,
    )


def test_a_latest_skill_echoed_back_pinned_is_not_skills_drift() -> None:
    latest = BetaManagedAgentsCustomSkill(skill_id="skill_style", type="custom", version="latest")
    pinned = BetaManagedAgentsCustomSkill(
        skill_id="skill_style", type="custom", version="1791535473768193"
    )
    agent = _skilled_agent(latest)
    recorded = _snapshot_from_created_session(
        _created_echoing(agent, pinned),
        repo_token_issued_at=None,
        vault_id=None,
        sent_skills=session_skills(agent),
    )

    assert identity_change_reasons(recorded, _desired_for(agent)) == (), (
        "MA resolving 'latest' to a version must not replace the session on every turn"
    )


def test_a_real_skill_change_after_creation_is_still_skills_drift() -> None:
    style = BetaManagedAgentsCustomSkill(skill_id="skill_style", type="custom", version="latest")
    charts = BetaManagedAgentsCustomSkill(skill_id="skill_charts", type="custom", version="latest")
    created_with = _skilled_agent(style)
    recorded = _snapshot_from_created_session(
        _created_echoing(created_with, style.model_copy(update={"version": "17"})),
        repo_token_issued_at=None,
        vault_id=None,
        sent_skills=session_skills(created_with),
    )

    assert identity_change_reasons(recorded, _desired_for(_skilled_agent(style, charts))) == (
        "skills",
    ), "adding a skill to the agent must still replace the session"


def _session_with_memory(*mounts: BetaManagedAgentsMemoryStoreResource) -> BetaManagedAgentsSession:
    return BetaManagedAgentsSession(
        id="sess_mem",
        agent=BetaManagedAgentsSessionAgent(
            id="agent_research",
            description=None,
            mcp_servers=[],
            model=BetaManagedAgentsModelConfig(id="claude-sonnet-5"),
            name="research-bot",
            skills=[],
            system="be useful",
            tools=[],
            type="agent",
            version=3,
        ),
        archived_at=None,
        created_at=_NOW,
        environment_id="env_science",
        metadata={},
        outcome_evaluations=[],
        resources=list(mounts),
        stats=BetaManagedAgentsSessionStats(),
        status="idle",
        title=None,
        type="session",
        updated_at=_NOW,
        usage=BetaManagedAgentsSessionUsage(),
        vault_ids=[],
    )


def test_multi_repo_helper_mounts_and_map_enter_snapshot() -> None:
    base = _session_with_memory()
    resources = [
        BetaManagedAgentsFileResource(
            id="res_map",
            created_at=_NOW,
            file_id="file_map",
            mount_path="/mnt/session/uploads/github-repos.tsv",
            type="file",
            updated_at=_NOW,
        ),
        BetaManagedAgentsFileResource(
            id="res_script",
            created_at=_NOW,
            file_id="file_script",
            mount_path="/mnt/session/uploads/github-repo.sh",
            type="file",
            updated_at=_NOW,
        ),
    ]
    session = base.model_copy(
        update={
            "resources": resources,
            "metadata": {
                "daimon_github_repo_map_sha256": "map-hash",
                "daimon_github_repo_script_sha256": "script-hash",
            },
        }
    )
    snapshot = _snapshot_from_created_session(
        session, repo_token_issued_at=1, vault_id=None, sent_skills=()
    )
    assert snapshot.github_repo_map_sha256 == "map-hash"
    assert snapshot.github_repo_script_sha256 == "script-hash"
    assert snapshot.github_repo_map_file_id == "file_map"
    assert snapshot.github_repo_map_resource_id == "res_map"
    assert snapshot.github_repo_script_file_id == "file_script"
    assert snapshot.github_repo_script_resource_id == "res_script"


@pytest.mark.parametrize(
    ("metadata", "shared_read_only"),
    [
        ({}, False),
        ({"daimon_private_dm": "routine:r1"}, False),
        ({"daimon_private_dm": "dm:owner"}, True),
        ({"daimon_channel": "web:person"}, True),
    ],
    ids=["room", "routine-transcript", "private-chat", "web-chat"],
)
def test_the_personal_store_is_told_apart_by_id_whatever_the_mount_order(
    metadata: dict[str, str], shared_read_only: bool
) -> None:
    personal = BetaManagedAgentsMemoryStoreResource(
        memory_store_id="memstore_alice", type="memory_store", access="read_write"
    )
    shared = BetaManagedAgentsMemoryStoreResource(
        memory_store_id="memstore_shared", type="memory_store", access="read_only"
    )

    for order in ((shared, personal), (personal, shared)):
        session = _session_with_memory(*order)
        session.metadata.update(metadata)
        snapshot = _snapshot_from_created_session(
            session,
            repo_token_issued_at=None,
            vault_id=None,
            sent_skills=[],
            personal_memory_store_ids=("memstore_alice",),
        )
        assert snapshot.memory_store_id == "memstore_shared"
        assert snapshot.personal_memory_store_id == "memstore_alice"
        assert not snapshot.memory_read_only, "one writable mount is writable memory"
        assert snapshot.shared_memory_read_only is shared_read_only
        retrieved = snapshot_from_retrieved_session(
            session, personal_memory_store_ids=("memstore_alice",)
        )
        assert fingerprint_identity(snapshot) == fingerprint_identity(retrieved)
        assert retrieved.shared_memory_read_only is shared_read_only


def test_a_read_only_held_web_session_records_channel_memory_only() -> None:
    session = _session_with_memory(
        BetaManagedAgentsMemoryStoreResource(
            memory_store_id="memstore_held", type="memory_store", access="read_only"
        )
    )
    session.metadata["daimon_channel"] = "web:visitor"
    snapshot = _snapshot_from_created_session(
        session,
        repo_token_issued_at=None,
        vault_id=None,
        sent_skills=(),
        memory_scope="channel:web:web:visitor",
    )
    assert snapshot.memory_read_only and not snapshot.shared_memory_read_only


@pytest.mark.parametrize(
    ("shared", "personal", "read_only"),
    [
        (None, None, False),
        ("read_only", None, True),
        ("read_write", None, False),
        (None, "read_only", True),
        (None, "read_write", False),
        ("read_only", "read_only", True),
        ("read_write", "read_write", False),
    ],
    ids=[
        "neither",
        "shared-ro",
        "shared-rw",
        "personal-ro",
        "personal-rw",
        "both-ro",
        "both-rw",
    ],
)
def test_memory_access_covers_every_mounted_store(
    shared: Literal["read_only", "read_write"] | None,
    personal: Literal["read_only", "read_write"] | None,
    read_only: bool,
) -> None:
    """A session holding only a personal mount (the shared store failed to
    provision) still has memory a read-only turn must not write."""
    mounts = [
        BetaManagedAgentsMemoryStoreResource(
            memory_store_id=store, type="memory_store", access=access
        )
        for store, access in (("memstore_shared", shared), ("memstore_alice", personal))
        if access is not None
    ]
    observed = _snapshot_from_created_session(
        _session_with_memory(*mounts),
        repo_token_issued_at=None,
        vault_id=None,
        sent_skills=[],
        personal_memory_store_ids=("memstore_alice",),
    )
    desired_read_only = _desired_snapshot(
        _agent(),
        hidden_mcp_server_names=frozenset(),
        env_sha256=None,
        memory_store_id="memstore_shared" if shared else None,
        personal_memory_store_id="memstore_alice" if personal else None,
        memory_read_only=True,
        vault_id=None,
    )

    assert observed.memory_read_only is read_only
    assert desired_read_only.memory_read_only is (shared is not None or personal is not None), (
        "a read-only turn wants read-only memory wherever any store is mounted"
    )
    if shared is not None or personal is not None:
        assert ("memory_access" in identity_change_reasons(observed, desired_read_only)) is (
            not read_only
        ), "a writable mount of either store is replaced for a read-only turn"


def test_a_snapshot_without_a_personal_store_keeps_its_recorded_fingerprint() -> None:
    """Rows recorded before personal memory have no such field. Their identity
    fingerprint must not move, or every live row would look changed."""
    snapshot = _desired_snapshot(
        _agent(),
        hidden_mcp_server_names=frozenset(),
        env_sha256=None,
        memory_store_id="memstore_7",
        vault_id=None,
    )
    legacy = SessionSnapshot.model_validate(
        snapshot.model_dump(exclude={"personal_memory_store_id"})
    )
    with_personal = snapshot.model_copy(update={"personal_memory_store_id": "memstore_alice"})

    assert fingerprint_identity(legacy) == fingerprint_identity(snapshot)
    assert fingerprint_identity(with_personal) != fingerprint_identity(snapshot)


def test_a_snapshot_recorded_before_dynamic_skills_keeps_its_fingerprint() -> None:
    """A row with nothing to load stores no `loadable_skills` and reads back with the same
    identity fingerprint; a loadable set is part of that identity."""
    snapshot = _desired_snapshot(
        _agent(),
        hidden_mcp_server_names=frozenset(),
        env_sha256=None,
        memory_store_id=None,
        vault_id=None,
    )
    stored = json.loads(snapshot.model_dump_json())
    assert "loadable_skills" not in stored, "an older row has no such field"
    parsed = SessionSnapshot.model_validate_json(json.dumps(stored))
    assert parsed == snapshot, "it round-trips"
    assert fingerprint_identity(parsed) == fingerprint_identity(snapshot), "same fingerprint"
    loads = snapshot.model_copy(update={"loadable_skills": (("skill_a", "1"),)})
    assert fingerprint_identity(loads) != fingerprint_identity(snapshot), "a loadable set counts"


@pytest.mark.parametrize(
    ("target", "field", "value"),
    [
        (target, field, value)
        for target, fields in (
            ("slot", ("name", "digest", "local_url", "credential_id", "first_jti")),
            ("mount", ("relay_vault_id", "execution_vault_id")),
            ("snapshot", ("vault_id",)),
        )
        for field in fields
        for value in ("", " ", " x", "x ", 1)
    ]
    + [
        ("slot", field, value)
        for field, values in (
            ("first_jti", (..., "bad-id", "00000000-0000-0000-0000-00000000000A")),
            ("channel_scoped", (..., 0, 1, "false")),
            ("expires_at", (100,)),
        )
        for value in values
    ]
    + [("duplicate", key, ...) for key in ("name", "local_url", "credential_id", "first_jti")]
    + [
        ("mount", "slots", []),
        ("mount", "relay_vault_id", ...),
        ("mount", "execution_vault_id", "vault-2"),
        ("mount", "expiry", 100),
        ("snapshot", "vault_id", None),
        pytest.param("snapshot", "vault_id", "vault-2", id="ordinary-relay-collision"),
        ("snapshot", "vault_id", "vault-3"),
        ("snapshot", "chat_session_id", ...),
        ("snapshot", "chat_session_id", "bad-id"),
        ("snapshot", "chat_session_id", "00000000-0000-0000-0000-00000000000A"),
        ("copied-slot", "credential_id", " "),
        ("copied-mount", "relay_vault_id", " "),
    ],
)
def test_invalid_door_mount_is_refused(
    door_slots: list[dict[str, object]], target: str, field: str, value: object
) -> None:
    mount = {"relay_vault_id": "vault-2", "execution_vault_id": "vault-3", "slots": door_slots}
    snapshot = {**_receiver_snapshot_fields(), "door_mount": mount}
    first, second = door_slots
    if target.startswith("copied-"):
        valid = SessionSnapshot.model_validate(snapshot).door_mount
        assert valid is not None, "validation must retain the mount before copying it"
        if target == "copied-slot":
            slot = valid.slots[0].model_copy(update={field: value})
            mount["slots"] = [slot, valid.slots[1]]
        else:
            snapshot["door_mount"] = valid.model_copy(update={field: value})
    elif target == "duplicate":
        second[field] = first[field]
    else:
        edited = {"slot": first, "mount": mount, "snapshot": snapshot}[target]
        if value is ...:
            edited.pop(field)
        else:
            edited[field] = value
    with pytest.raises(ValidationError):
        SessionSnapshot.model_validate(snapshot)


def test_a_snapshot_recorded_with_the_external_flag_still_parses() -> None:
    """Earlier builds recorded `is_external` for someone from another organisation:
    such a row reads as anyone's, so their session is kept and upgraded in place."""
    snapshot = _desired_snapshot(
        _agent(),
        hidden_mcp_server_names=frozenset(),
        env_sha256=None,
        memory_store_id=None,
        vault_id=None,
    )
    stored = json.loads(snapshot.model_dump_json()) | {"is_external": True}

    parsed = SessionSnapshot.model_validate_json(json.dumps(stored))

    assert parsed == snapshot, "the old flag is ignored"
    assert fingerprint_identity(parsed) == fingerprint_identity(snapshot), (
        "the old flag no longer counts as session identity"
    )


def test_old_snapshot_unavailability_fields_are_ignored() -> None:
    snapshot = _desired_snapshot(
        _agent(),
        hidden_mcp_server_names=frozenset(),
        env_sha256=None,
        memory_store_id=None,
        vault_id=None,
    )
    legacy = SessionSnapshot.model_validate(
        {
            **snapshot.model_dump(exclude={"unavailable_repos"}),
            "unavailable_repo_urls": ("https://github.com/acme/refused",),
            "unavailable_since": _NOW,
            "unavailable_notice_announced": False,
        }
    )
    assert legacy.unavailable_repos == ()
    assert legacy.unavailable_notice_pending == ()
    assert valid_unavailable_repo_urls(legacy, now=_NOW) == ()


def test_refusal_keeps_first_time_and_announces_once_until_access_returns() -> None:
    url = "https://github.com/acme/refused"
    snapshot = _desired_snapshot(
        _agent(),
        hidden_mcp_server_names=frozenset(),
        env_sha256=None,
        memory_store_id=None,
        vault_id=None,
    )
    first = snapshot.model_copy(update=refreshed_unavailable_state(snapshot, (url,), now=_NOW))
    assert first.unavailable_repos == ((url, _NOW),)
    assert first.unavailable_notice_pending == (url,)
    dropped_before_notice = first.model_copy(
        update=refreshed_unavailable_state(first, (), now=_NOW + timedelta(minutes=61))
    )
    assert dropped_before_notice.unavailable_repos == ()
    assert dropped_before_notice.unavailable_notice_pending == (url,)
    announced = first.model_copy(
        update={
            "unavailable_notice_pending": (),
            "unavailable_notice_sent": (url,),
        }
    )
    later = _NOW + timedelta(minutes=40)
    refused_again = announced.model_copy(
        update=refreshed_unavailable_state(announced, (url,), now=later)
    )
    assert refused_again.unavailable_repos == ((url, _NOW),)
    assert refused_again.unavailable_notice_pending == ()
    dropped = refused_again.model_copy(
        update=refreshed_unavailable_state(refused_again, (), now=later)
    )
    assert dropped.unavailable_repos == ()
    assert dropped.unavailable_notice_sent == ()
    anew = dropped.model_copy(update=refreshed_unavailable_state(dropped, (url,), now=later))
    assert anew.unavailable_repos == ((url, later),)
    assert anew.unavailable_notice_pending == (url,)


def test_native_fast_model_is_in_session_identity_and_pricing():
    agent = _agent(model_id="claude-opus-5-5")
    kwargs = dict(
        hidden_mcp_server_names=frozenset(),
        environment_id="env",
        env_sha256=None,
        repo_url=None,
        repo_branch=None,
        memory_store_id=None,
        vault_id=None,
        tool_safety=OPEN_TOOL_SAFETY,
    )
    standard = desired_snapshot(agent, **kwargs)
    agent = agent.model_copy(
        update={"model": BetaManagedAgentsModelConfig(id="claude-opus-5-5", speed="fast")}
    )
    fast = desired_snapshot(agent, **kwargs)
    assert fast.model_id == "claude-opus-5-5"
    assert fast.pricing_id == "claude-opus-5-5-fast"
    assert identity_change_reasons(standard, fast) == ("model",)
    assert fingerprint_identity(fast) != fingerprint_identity(standard)


def test_a_chosen_effort_is_session_identity_and_absent_when_unset() -> None:
    """A conversation's effort replaces the session; no effort keeps every stored form."""
    kwargs = dict(
        hidden_mcp_server_names=frozenset(),
        environment_id="env",
        env_sha256=None,
        repo_url=None,
        repo_branch=None,
        memory_store_id=None,
        vault_id=None,
        tool_safety=OPEN_TOOL_SAFETY,
    )
    plain = desired_snapshot(_agent(), **kwargs)
    low = desired_snapshot(_agent(), model_effort="low", **kwargs)
    high = desired_snapshot(_agent(), model_effort="high", **kwargs)
    assert "model_effort" not in plain.model_dump(mode="json")
    assert low.model_dump(mode="json")["model_effort"] == "low"
    assert identity_change_reasons(plain, low) == ("model",)
    assert identity_change_reasons(low, high) == ("model",)
    assert identity_change_reasons(low, low) == ()
    assert len({fingerprint_identity(s) for s in (plain, low, high)}) == 3


def test_a_daimon_rule_changes_the_tools_hash_and_clearing_it_restores_the_hash() -> None:
    """The bind-time drift check sees a rule added or cleared since the session was made."""
    from daimon.core.session_compat import (
        DEFAULT_MA_CAPABILITIES,
        ReuseAsIs,
        UpdateInPlace,
        decide_session_compatibility,
    )
    from daimon.core.tool_safety import ToolSafetyPolicy
    from daimon.testing.ma_models import ma_agent

    agent = ma_agent(
        tools=[
            {
                "type": "mcp_toolset",
                "mcp_server_name": "daimon-mcp",
                "configs": [],
                "default_config": {"enabled": True, "permission_policy": {"type": "always_allow"}},
            },
            {
                "type": "mcp_toolset",
                "mcp_server_name": "linear",
                "configs": [],
                "default_config": {"enabled": True, "permission_policy": {"type": "always_allow"}},
            },
        ],
        mcp_servers=[
            {"name": "daimon-mcp", "type": "url", "url": "https://mcp.example/mcp"},
            {"name": "linear", "type": "url", "url": "https://linear.example/mcp"},
        ],
    )
    policy = ToolSafetyPolicy(enabled=True, agent_rules=True)

    def desired(rule_tools: frozenset[str] = frozenset()) -> SessionSnapshot:
        return _desired_snapshot(
            agent,
            hidden_mcp_server_names=frozenset(),
            environment_id="env",
            env_sha256=None,
            memory_store_id=None,
            vault_id=None,
            tool_safety=policy,
            public_url="https://mcp.example/mcp",
            daimon_rule_tools=rule_tools,
        )

    base = desired()
    assert desired(frozenset()).tools_sha256 == base.tools_sha256
    asking = desired(frozenset({"hubspot_update_objects"}))
    assert asking.tools_sha256 != base.tools_sha256
    assert desired(frozenset({"hubspot_update_objects"})).tools_sha256 == asking.tools_sha256
    assert desired(frozenset({"get_session"})).tools_sha256 != asking.tools_sha256
    assert asking.mcp_servers_sha256 == base.mcp_servers_sha256

    added = decide_session_compatibility(
        recorded=base, desired=asking, capabilities=DEFAULT_MA_CAPABILITIES, now=_NOW
    )
    assert isinstance(added, UpdateInPlace) and added.reasons == ("tools",)
    cleared = decide_session_compatibility(
        recorded=asking, desired=desired(), capabilities=DEFAULT_MA_CAPABILITIES, now=_NOW
    )
    assert isinstance(cleared, UpdateInPlace) and cleared.reasons == ("tools",)
    assert isinstance(
        decide_session_compatibility(
            recorded=desired(), desired=desired(), capabilities=DEFAULT_MA_CAPABILITIES, now=_NOW
        ),
        ReuseAsIs,
    )
    # Rules switched off: the same rows leave the hash alone.
    off = _desired_snapshot(
        agent,
        hidden_mcp_server_names=frozenset(),
        environment_id="env",
        env_sha256=None,
        memory_store_id=None,
        vault_id=None,
        tool_safety=ToolSafetyPolicy(enabled=True),
        public_url="https://mcp.example/mcp",
        daimon_rule_tools=frozenset({"hubspot_update_objects"}),
    )
    assert off.tools_sha256 == base.tools_sha256


def _desired(system_override: str | None) -> SessionSnapshot:
    return _desired_snapshot(
        _agent(),
        hidden_mcp_server_names=frozenset(),
        env_sha256="abc",
        memory_store_id="memstore_1",
        vault_id="vault_1",
        system_override=system_override,
    )


@pytest.mark.parametrize(
    ("sealed", "identity"),
    [
        (False, "1695627b8dea1cd8a7c2b5cdaf4a81c8885d974ac9ae098f576e1cff8ef1d088"),
        (True, "6150a06a324ed12163fe3605ec31c9b4fbd52be62da8adefea619450acfe7552"),
    ],
    ids=["unsealed", "sealed"],
)
def test_room_memory_keeps_its_predeployment_snapshot_and_fingerprints(
    sealed: bool, identity: str
) -> None:
    # Captured with the desired snapshot builder before private memory access was added.
    snapshot = _desired_snapshot(
        _agent(),
        hidden_mcp_server_names=frozenset(),
        env_sha256="abc",
        memory_store_id="memstore_1",
        personal_memory_store_id="memstore_personal",
        memory_read_only=sealed,
        vault_id="vault_1",
    )
    fields = snapshot.model_dump(mode="json", exclude_defaults=True)
    assert fields == {
        "ma_agent_id": "agent_research",
        "model_id": "claude-sonnet-5",
        "system_sha256": "00cfaff22b91d98da477bb5205abd4f50dc6ca0c227019522f004561496ed259",
        "skills_sha256": "4f53cda18c2baa0c0354bb5f9a3ecbe5ed12ab4d8e11ba873c2f11161202b945",
        "environment_id": "env_science",
        "github_mode": "app",
        "repo_url": None,
        "repo_branch": None,
        "memory_store_id": "memstore_1",
        "personal_memory_store_id": "memstore_personal",
        "vault_id": "vault_1",
        "tools_sha256": "4f53cda18c2baa0c0354bb5f9a3ecbe5ed12ab4d8e11ba873c2f11161202b945",
        "mcp_servers_sha256": "4f53cda18c2baa0c0354bb5f9a3ecbe5ed12ab4d8e11ba873c2f11161202b945",
        "env_sha256": "abc",
        "agent_version": 3,
        "agent_name": "research-bot",
        **({"memory_read_only": True} if sealed else {}),
    }
    assert fingerprint_identity(snapshot) == identity
    assert fingerprint_mutable(snapshot) == (
        "3f92c9f6425be1ff76e2221345298a22700be07fc5a3aae122d0d10515d26ae3"
    )
    assert identity_change_reasons(SessionSnapshot.model_validate(fields), snapshot) == ()


def test_a_system_override_is_what_the_desired_session_hashes() -> None:
    plain = _desired(None)
    variant = _desired("be useful, on Teams")

    assert plain.system_sha256 == hash_system("be useful"), "no override: the agent's own prompt"
    assert variant.system_sha256 == hash_system("be useful, on Teams")
    assert variant.skills_sha256 == plain.skills_sha256, "only the system axis moves"


# --- GitHub MCP transport -----------------------------------------------------

_DAIMON_URL = "https://daimon.example.com/mcp"


def _github_agent() -> BetaManagedAgentsAgent:
    """An agent with GitHub's hosted MCP server and Daimon's own attached."""
    return BetaManagedAgentsAgent.model_validate(
        {
            **_agent().model_dump(),
            "mcp_servers": [
                {"name": "github", "type": "url", "url": GITHUB_COPILOT_MCP_URL},
                {"name": "daimon-mcp", "type": "url", "url": _DAIMON_URL},
            ],
            "tools": [
                {
                    "type": "mcp_toolset",
                    "mcp_server_name": "github",
                    "default_config": {
                        "enabled": True,
                        "permission_policy": {"type": "always_allow"},
                    },
                    "configs": [],
                }
            ],
        }
    )


def _github_desired(**overrides: object) -> SessionSnapshot:
    return desired_snapshot(
        _github_agent(),
        hidden_mcp_server_names=frozenset(),
        environment_id="env_science",
        env_sha256=None,
        repo_url=None,
        repo_branch=None,
        memory_store_id="memstore_1",
        vault_id="vlt_app",
        github_mode="app",
        repo_urls=("https://github.com/acme/app",),
        token_repo_urls=("https://github.com/acme/app", "https://github.com/client-org/product"),
        token_scopes=((771, 0, (101,), 1, "t1"), (772, 0, (201,), 1, "t2")),
        chat_session_id="chat-1",
        tool_safety=ToolSafetyPolicy(enabled=True),
        public_url=_DAIMON_URL,
        **overrides,  # pyright: ignore[reportArgumentType]
    )


#: A two-installation App session's snapshot as stored before GitHub routing
#: existed, and its fingerprints, all computed with that code (2026-11-06).
_STORED_BEFORE_ROUTING: dict[str, object] = {
    "agent_name": "research-bot",
    "agent_version": 3,
    "chat_session_id": "chat-1",
    "env_file_id": None,
    "env_resource_id": None,
    "env_sha256": None,
    "environment_id": "env_science",
    "github_mode": "app",
    "ma_agent_id": "agent_research",
    "mcp_servers_sha256": "8937719a678ba221abc87a6901168498ed431853b1507d51e0adcf9ebd87145d",
    "memory_read_only": False,
    "memory_store_id": "memstore_1",
    "model_id": "claude-sonnet-5",
    "model_speed": "standard",
    "personal_memory_store_id": None,
    "repo_branch": None,
    "repo_mount_path": None,
    "repo_resource_id": None,
    "repo_resource_ids": {},
    "repo_token_issued_at": None,
    "repo_url": None,
    "repo_urls": ["https://github.com/acme/app"],
    "schema_version": 1,
    "skills_sha256": "4f53cda18c2baa0c0354bb5f9a3ecbe5ed12ab4d8e11ba873c2f11161202b945",
    "system_sha256": "00cfaff22b91d98da477bb5205abd4f50dc6ca0c227019522f004561496ed259",
    "token_repo_urls": [
        "https://github.com/acme/app",
        "https://github.com/client-org/product",
    ],
    "token_scopes": [[771, 0, [101], 1, "t1"], [772, 0, [201], 1, "t2"]],
    "tools_sha256": "0641fb6d8f04d68896fb160ba848401fb6023874ae9b4b2a8395834460b4d432",
    "vault_id": "vlt_app",
}
_IDENTITY_BEFORE_ROUTING = "3d6632704c576dab7a4ead75aa40135f739998915980bd385cc260d3f98b8efc"
_MUTABLE_BEFORE_ROUTING = "699500b72fe83004a50653f3909e94298734d114318282b33b2bd3d4f507c8ff"


def test_a_snapshot_stored_before_github_routing_hashes_as_it_did() -> None:
    """Absent means direct: existing sessions are neither updated nor replaced."""
    stored = SessionSnapshot.model_validate(_STORED_BEFORE_ROUTING)
    desired = _github_desired()

    assert stored.github_transport == "direct"
    assert json.loads(stored.model_dump_json()) == _STORED_BEFORE_ROUTING, (
        "a direct snapshot is stored exactly as before: no new key"
    )
    assert json.loads(desired.model_dump_json()) == _STORED_BEFORE_ROUTING
    explicit_null = SessionSnapshot.model_validate({**_STORED_BEFORE_ROUTING, "door_mount": None})
    assert json.loads(explicit_null.model_dump_json()) == _STORED_BEFORE_ROUTING, "omit null mounts"
    for snapshot in (stored, desired, explicit_null):
        assert snapshot.door_mount is None, "old and explicitly null mounts read as absent"
        assert fingerprint_identity(snapshot) == _IDENTITY_BEFORE_ROUTING
        assert fingerprint_mutable(snapshot) == _MUTABLE_BEFORE_ROUTING


def _routed_session(metadata: dict[str, str]) -> BetaManagedAgentsSession:
    return BetaManagedAgentsSession(
        id="sess_routed",
        agent=BetaManagedAgentsSessionAgent(
            id="agent_research",
            description=None,
            mcp_servers=[
                BetaManagedAgentsMCPServerURLDefinition(
                    name="github", type="url", url=github_router_url(_DAIMON_URL)
                ),
                BetaManagedAgentsMCPServerURLDefinition(
                    name="daimon-mcp", type="url", url=session_mcp_url(_DAIMON_URL, "chat-1")
                ),
            ],
            model=BetaManagedAgentsModelConfig(id="claude-sonnet-5"),
            name="research-bot",
            skills=[],
            system="be useful",
            tools=[],
            type="agent",
            version=3,
        ),
        archived_at=None,
        created_at=_NOW,
        environment_id="env_science",
        metadata=metadata,
        outcome_evaluations=[],
        resources=[],
        stats=BetaManagedAgentsSessionStats(),
        status="idle",
        title=None,
        type="session",
        updated_at=_NOW,
        usage=BetaManagedAgentsSessionUsage(),
        vault_ids=["vlt_app"],
    )


def test_a_routed_session_keeps_the_router_whatever_the_setting_says_later() -> None:
    """The mode comes from the session's own stamp, and the desired servers follow
    the recorded mode. Nothing the router setting says reaches either."""
    recorded = _snapshot_from_created_session(
        _routed_session({MA_METADATA_KEY_GITHUB_TRANSPORT: "router"}),
        repo_token_issued_at=None,
        vault_id="vlt_app",
        sent_skills=[],
    )
    unstamped = _snapshot_from_created_session(
        _routed_session({}), repo_token_issued_at=None, vault_id="vlt_app", sent_skills=[]
    )
    desired = _github_desired(github_transport=recorded.github_transport)

    assert recorded.github_transport == "router"
    assert unstamped.github_transport == "direct"
    assert json.loads(recorded.model_dump_json())["github_transport"] == "router"
    assert SessionSnapshot.model_validate_json(recorded.model_dump_json()) == recorded
    assert desired.mcp_servers_sha256 == recorded.mcp_servers_sha256, (
        "a routed session is not pushed back to GitHub's URL"
    )
    assert _github_desired().mcp_servers_sha256 != recorded.mcp_servers_sha256
    assert fingerprint_identity(desired) == fingerprint_identity(_github_desired()), (
        "the transport is not session identity: it never replaces a session"
    )


def test_only_github_hosted_server_moves_to_the_router_under_its_own_name() -> None:
    servers = session_mcp_servers(
        _github_agent(),
        frozenset(),
        tool_safety=OPEN_TOOL_SAFETY,
        public_url=_DAIMON_URL,
        github_transport="router",
    )
    assert [(server.name, server.url) for server in servers] == [
        ("github", "https://daimon.example.com/github/mcp"),
        ("daimon-mcp", _DAIMON_URL),
    ]
    direct = session_mcp_servers(
        _github_agent(), frozenset(), tool_safety=OPEN_TOOL_SAFETY, public_url=_DAIMON_URL
    )
    assert [server.url for server in direct] == [GITHUB_COPILOT_MCP_URL, _DAIMON_URL]
    assert session_mcp_servers(
        _github_agent(),
        frozenset(),
        tool_safety=OPEN_TOOL_SAFETY,
        public_url=None,
        github_transport="router",
    ) == list(_github_agent().mcp_servers), "no public URL, no router"


# Captured from main before memory_store_id became optional.
_RECORDED_SNAPSHOT_JSON = (
    '{"schema_version":1,"ma_agent_id":"agent_1","model_id":"claude-sonnet-4-6",'
    '"model_speed":"standard","system_sha256":null,"skills_sha256":"skills",'
    '"environment_id":"env_1","github_mode":"legacy","repo_urls":[],"token_repo_urls":[],'
    '"repo_url":null,"repo_branch":null,"memory_store_id":%s,"memory_read_only":false,'
    '"personal_memory_store_id":null,"vault_id":null,%s"tools_sha256":"tools",'
    '"mcp_servers_sha256":"servers","env_sha256":null,"env_file_id":null,'
    '"env_resource_id":null,"repo_resource_id":null,"repo_resource_ids":{},'
    '"repo_mount_path":null,"repo_token_issued_at":null,"agent_version":1,"agent_name":"Research"}'
)


def test_a_saved_snapshot_can_omit_its_memory_store_id() -> None:
    stored = json.loads(_RECORDED_SNAPSHOT_JSON % ("null", ""))
    del stored["memory_store_id"]

    snapshot = SessionSnapshot.model_validate(stored)

    assert snapshot.memory_store_id is None
    assert snapshot.model_dump_json() == _RECORDED_SNAPSHOT_JSON % ("null", "")


@pytest.mark.parametrize(
    ("store_json", "scope_json", "identity"),
    [
        pytest.param(
            "null",
            "",
            "689d4523b52f3dd5c82cf0197b0825d6a63ec5dff3a4f344c250b0355a982a44",
            id="no-store",
        ),
        pytest.param(
            '"memstore_shared"',
            "",
            "202a60fedc4ad7285ccbf1b1a41b199f7a26d411f8a1a23b52f828ec544f23e0",
            id="shared-store",
        ),
        pytest.param(
            '"memstore_held"',
            '"memory_scope":"channel:discord:room",',
            "98a121835fc1aaee9ef24262a57d6d3bf054965a41da0acf4c9a510c82baee09",
            id="held-room",
        ),
    ],
)
def test_recorded_memory_shapes_keep_their_json_and_fingerprints(
    store_json: str, scope_json: str, identity: str
) -> None:
    stored = _RECORDED_SNAPSHOT_JSON % (store_json, scope_json)
    snapshot = SessionSnapshot.model_validate_json(stored)

    assert snapshot.model_dump_json() == stored
    assert fingerprint_identity(snapshot) == identity
    assert fingerprint_mutable(snapshot) == (
        "45f5f113fbff1420470c9d1aa823ce328e147bfbc829399616d7da5535235df6"
    )
