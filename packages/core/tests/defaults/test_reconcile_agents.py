from __future__ import annotations

import json
import re
import uuid
from collections.abc import Awaitable, Callable
from datetime import UTC, datetime
from functools import partial
from pathlib import Path
from typing import Any, cast

import httpx
import pytest
from anthropic import AsyncAnthropic
from daimon.core.agent_guidance import (
    CREDENTIAL_GUIDANCE_BLOCK,
    apply_credential_guidance,
)
from daimon.core.defaults.ma_index import find_agent_by_daimon_tag
from daimon.core.defaults.metadata import (
    MA_METADATA_KEY_ACCOUNT,
    MA_METADATA_KEY_MANAGED,
    MA_METADATA_KEY_NAME,
    MA_METADATA_KEY_TENANT,
    tenant_scoped_display_title,
)
from daimon.core.defaults.owned import AgentNameTaken
from daimon.core.defaults.provisioning import reconcile_tenant_defaults, verify_tenant_defaults
from daimon.core.defaults.reconcile_agents import reconcile_agent
from daimon.core.defaults.report import (
    Action,
    ApplyReport,
    ResourceOutcome,
    classify_verification,
)
from daimon.core.errors import DaimonError, DefaultsError
from daimon.core.specs import AgentSpec, SkillRef, SpecError
from daimon.testing.builders import skill_listed
from daimon.testing.factories import make_tenant
from daimon.testing.ma_models import ma_agent
from daimon.testing.room_spaces import record_steps, save_space_agents, save_unreadable_policy
from daimon.testing.shared_helpers import door_settings
from mux.testing.drivers.anthropic.ma import (
    FakeMAState,
    MARouter,
    list_response,
    make_archive_agent_handler,
    make_fake_ma_handler,
)
from mux.testing.drivers.anthropic.ma import build_fake_anthropic as build_fake_anthropic_http
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

TENANT_ID = uuid.UUID("00000000-0000-0000-0000-000000000001")

_reconcile_agent = partial(reconcile_agent, tenant_id=TENANT_ID, dry_run=False, settings=None)

_DEFAULT_MCP_URL = "https://daimon.example/mcp"
_OTHER_MCP_URL = "https://other.example/mcp"
_GITHUB_MCP_URL = "https://api.githubcopilot.com/mcp"


def _agent_spec(
    skills: list[SkillRef] | None = None,
    mcp_servers: list[Any] | None = None,
) -> AgentSpec:
    tools: list[Any] = [{"type": "agent_toolset_20260401", "configs": [{"name": "bash"}]}]
    # AgentSpec validates that mcp_servers implies a matching mcp_toolset.
    # The factory adds one per declared server so authoring tests don't trip
    # the validator (which exists to catch hand-authored mistakes, not these).
    for server in mcp_servers or []:
        tools.append({"type": "mcp_toolset", "mcp_server_name": server["name"]})
    return AgentSpec(
        name="daimon",
        model="claude-sonnet-4-6",
        system="You are daimon.",
        tools=tools,
        skills=skills or [],
        mcp_servers=mcp_servers,
    )


def _tagged_agent(
    *,
    id_: str,
    name: str,
    tenant_id: uuid.UUID,
    version: int = 1,
    created_at: str = "2026-04-21T00:00:00Z",
    account_id: uuid.UUID | None = None,
    managed: bool = False,
) -> dict[str, Any]:
    metadata: dict[str, str] = {
        MA_METADATA_KEY_TENANT: str(tenant_id),
        MA_METADATA_KEY_NAME: name,
    }
    if account_id is not None:
        metadata[MA_METADATA_KEY_ACCOUNT] = str(account_id)
    if managed:
        metadata[MA_METADATA_KEY_MANAGED] = "true"
    return ma_agent(
        id=id_,
        name=name,
        model="claude-opus-4-7",
        metadata=metadata,
        version=version,
        created_at=datetime.fromisoformat(created_at),
    ).model_dump(mode="json")


def _router_with_agents(agents: list[dict[str, Any]]) -> MARouter:
    """Router with the list route plus a per-id retrieve route.

    `reconcile_agent`'s update path now goes through
    `update_agent_with_version_retry`, which retrieves the agent by id before
    applying the update (in addition to the `find_agents_by_daimon_tag` list
    call). Registering both here means every existing update-path test keeps
    working without change; only a real 409 needs its own bespoke router.
    """
    router = MARouter()
    router.add("GET", r"/v1/agents", lambda req, _m: list_response(agents))

    def _retrieve(req: httpx.Request, match: re.Match[str]) -> httpx.Response:
        agent_id = match.group(1)
        for agent in agents:
            if agent["id"] == agent_id:
                return httpx.Response(200, json=agent)
        return httpx.Response(
            404,
            json={"type": "error", "error": {"type": "not_found_error", "message": "not found"}},
        )

    router.add("GET", r"/v1/agents/([^/]+)", _retrieve)
    return router


async def test_reconcile_agent_creates_when_not_on_ma() -> None:
    """No MA match → CREATE path; resolved skills and metadata sent in POST body."""
    spec = _agent_spec()
    router = _router_with_agents([])
    created_payload: dict[str, Any] = {}

    def on_create(req: httpx.Request, _m: object) -> httpx.Response:
        created_payload.update(json.loads(req.content))
        return httpx.Response(
            200,
            json=_tagged_agent(id_="ag_new", name=spec.name, tenant_id=TENANT_ID),
        )

    router.add("POST", r"/v1/agents", on_create)
    client = build_fake_anthropic_http(router.dispatch)

    outcome = await _reconcile_agent(client, spec)
    assert outcome.action is Action.CREATED
    assert outcome.anthropic_id == "ag_new"
    md = created_payload["metadata"]
    assert md["daimon_tenant"] == str(TENANT_ID)
    assert md["daimon_name"] == "daimon"
    assert md["daimon_managed"] == "true", (
        "reconcile must stamp daimon_managed=true so sweep distinguishes defaults from user forks"
    )
    assert "daimon_spec_hash" in md, "reconcile must stamp daimon_spec_hash for L13 idempotency"
    assert len(md["daimon_spec_hash"]) == 16, "spec hash is 16 hex chars"


async def test_reconcile_agent_updates_when_on_ma() -> None:
    """MA match found → UPDATE path; version from MA response, not DB."""
    spec = _agent_spec()
    router = _router_with_agents(
        [_tagged_agent(id_="ag_1", name=spec.name, tenant_id=TENANT_ID, version=3)]
    )
    updated_payload: dict[str, Any] = {}

    def on_update(req: httpx.Request, _m: object) -> httpx.Response:
        updated_payload.update(json.loads(req.content))
        return httpx.Response(
            200,
            json=_tagged_agent(id_="ag_1", name=spec.name, tenant_id=TENANT_ID, version=4),
        )

    router.add("POST", r"/v1/agents/ag_1", on_update)
    client = build_fake_anthropic_http(router.dispatch)

    outcome = await _reconcile_agent(client, spec)
    assert outcome.action is Action.UPDATED
    assert outcome.anthropic_id == "ag_1"
    assert updated_payload["version"] == 3, "version from MA match, not from DB"


async def test_reconcile_agent_dry_run_create() -> None:
    """dry_run=True with no MA match → CREATED action, no write calls, no anthropic_id."""
    spec = _agent_spec()
    # No POST handler — router raises if reconcile tries to write.
    router = _router_with_agents([])
    client = build_fake_anthropic_http(router.dispatch)

    outcome = await _reconcile_agent(client, spec, dry_run=True)
    assert outcome.action is Action.CREATED
    assert outcome.anthropic_id is None


async def test_reconcile_agent_dry_run_update() -> None:
    """dry_run=True with MA match → UPDATED action, no write calls, no anthropic_id."""
    spec = _agent_spec()
    # No POST handler for update — router raises if reconcile tries to write.
    router = _router_with_agents([_tagged_agent(id_="ag_1", name=spec.name, tenant_id=TENANT_ID)])
    client = build_fake_anthropic_http(router.dispatch)

    outcome = await _reconcile_agent(client, spec, dry_run=True)
    assert outcome.action is Action.UPDATED
    assert outcome.anthropic_id is None


async def test_reconcile_agent_creates_with_custom_skills() -> None:
    """Custom skill refs are resolved via MA skills list; resolved id sent in POST body."""
    spec = _agent_spec(skills=[SkillRef(type="custom", skill_id="brainstorming")])
    router = MARouter()
    # Skills list must return the skill so resolve_refs can find it.
    canonical_title = tenant_scoped_display_title(tenant_id=TENANT_ID, name="brainstorming")
    router.add(
        "GET",
        r"/v1/skills",
        lambda req, _m: list_response(
            [skill_listed(id="sk_resolved", display_title=canonical_title).model_dump(mode="json")]
        ),
    )
    router.add("GET", r"/v1/agents", lambda req, _m: list_response([]))
    created_payload: dict[str, Any] = {}

    def on_create(req: httpx.Request, _m: object) -> httpx.Response:
        created_payload.update(json.loads(req.content))
        return httpx.Response(
            200,
            json=_tagged_agent(id_="ag_new", name=spec.name, tenant_id=TENANT_ID),
        )

    router.add("POST", r"/v1/agents", on_create)
    client = build_fake_anthropic_http(router.dispatch)

    outcome = await reconcile_agent(
        client,
        spec,
        tenant_id=TENANT_ID,
        dry_run=False,
        skills_view=[],  # Apply must ignore a stale dry-run snapshot.
        settings=None,
    )
    assert outcome.action is Action.CREATED
    assert created_payload["skills"] == [{"type": "custom", "skill_id": "sk_resolved"}], (
        "resolved MA skill id must be sent in the POST body"
    )


async def test_reconcile_agent_appends_default_mcp_when_public_url_set_on_create() -> None:
    """public_url set + no MA match → CREATE path; mcp_servers in POST body contains default URL."""
    spec = _agent_spec()
    router = _router_with_agents([])
    created_payload: dict[str, Any] = {}

    def on_create(req: httpx.Request, _m: object) -> httpx.Response:
        created_payload.update(json.loads(req.content))
        return httpx.Response(
            200,
            json=_tagged_agent(id_="ag_new", name=spec.name, tenant_id=TENANT_ID),
        )

    router.add("POST", r"/v1/agents", on_create)
    client = build_fake_anthropic_http(router.dispatch)

    outcome = await _reconcile_agent(client, spec, public_url=_DEFAULT_MCP_URL)
    assert outcome.action is Action.CREATED, "create path must fire when no MA match"
    mcp_servers = created_payload.get("mcp_servers")
    assert mcp_servers is not None, "POST body must contain mcp_servers when public_url is set"
    assert len(mcp_servers) == 1, "POST body must contain exactly one mcp_servers entry"
    assert mcp_servers[0].get("url") == _DEFAULT_MCP_URL, (
        "POST body mcp_servers entry must have the default URL"
    )
    tools = created_payload.get("tools")
    assert tools is not None, "POST body must contain tools when public_url is set"
    mcp_toolsets = [t for t in tools if t.get("type") == "mcp_toolset"]
    assert len(mcp_toolsets) == 1, f"POST body must contain exactly one mcp_toolset; got {tools!r}"
    assert mcp_toolsets[0].get("mcp_server_name") == "daimon-mcp", (
        "mcp_toolset must reference mcp_server_name='daimon-mcp'"
    )
    # dump_agent_spec injects permission_policy at the boundary; verify it landed.
    assert mcp_toolsets[0].get("default_config", {}).get("permission_policy") == {
        "type": "always_allow"
    }, "dump_agent_spec must inject always_allow permission_policy on the daimon-mcp toolset"


async def test_reconcile_agent_no_op_for_mcp_servers_when_public_url_is_none() -> None:
    """public_url=None + spec has no mcp_servers → POST body must NOT contain mcp_servers key."""
    spec = _agent_spec()  # mcp_servers=None by default
    router = _router_with_agents([])
    created_payload: dict[str, Any] = {}

    def on_create(req: httpx.Request, _m: object) -> httpx.Response:
        created_payload.update(json.loads(req.content))
        return httpx.Response(
            200,
            json=_tagged_agent(id_="ag_new", name=spec.name, tenant_id=TENANT_ID),
        )

    router.add("POST", r"/v1/agents", on_create)
    client = build_fake_anthropic_http(router.dispatch)

    outcome = await _reconcile_agent(client, spec, public_url=None)
    assert outcome.action is Action.CREATED, "create path must fire when no MA match"
    assert "mcp_servers" not in created_payload, (
        "POST body must NOT contain mcp_servers when public_url is None and spec has no mcp_servers"
    )
    tools = created_payload.get("tools") or []
    mcp_toolsets = [t for t in tools if t.get("type") == "mcp_toolset"]
    assert mcp_toolsets == [], (
        f"POST body must NOT contain a daimon-mcp mcp_toolset when public_url is None; got {tools!r}"
    )


async def test_reconcile_agent_preserves_author_mcp_and_appends_default_on_update() -> None:
    """spec has author mcp_servers; update branch fires; body has both entries in order."""
    spec = _agent_spec(mcp_servers=[{"name": "other-mcp", "type": "url", "url": _GITHUB_MCP_URL}])
    router = _router_with_agents(
        [_tagged_agent(id_="ag_1", name=spec.name, tenant_id=TENANT_ID, version=2)]
    )
    updated_payload: dict[str, Any] = {}

    def on_update(req: httpx.Request, _m: object) -> httpx.Response:
        updated_payload.update(json.loads(req.content))
        return httpx.Response(
            200,
            json=_tagged_agent(id_="ag_1", name=spec.name, tenant_id=TENANT_ID, version=3),
        )

    router.add("POST", r"/v1/agents/ag_1", on_update)
    client = build_fake_anthropic_http(router.dispatch)

    outcome = await _reconcile_agent(client, spec, public_url=_DEFAULT_MCP_URL)
    assert outcome.action is Action.UPDATED, "update path must fire when MA match found"
    mcp_servers = updated_payload.get("mcp_servers")
    assert mcp_servers is not None, "PATCH body must contain mcp_servers"
    assert len(mcp_servers) == 2, (
        "PATCH body must contain exactly 2 mcp_servers entries (author + default); "
        f"got {mcp_servers!r}"
    )
    assert mcp_servers[0].get("url") == _GITHUB_MCP_URL, (
        "first mcp_servers entry must be the author entry"
    )
    assert mcp_servers[1].get("url") == _DEFAULT_MCP_URL, (
        "second mcp_servers entry must be the default URL"
    )
    tools = updated_payload.get("tools")
    assert tools is not None, "PATCH body must contain tools (default toolset injected)"
    mcp_toolsets = [t for t in tools if t.get("type") == "mcp_toolset"]
    assert any(t.get("mcp_server_name") == "daimon-mcp" for t in mcp_toolsets), (
        f"PATCH body tools must contain a daimon-mcp mcp_toolset; got {tools!r}"
    )
    # Existing agent_toolset_20260401 from _agent_spec must be preserved.
    agent_toolsets = [t for t in tools if t.get("type") == "agent_toolset_20260401"]
    assert len(agent_toolsets) == 1, "author agent_toolset must be preserved alongside daimon-mcp"


async def test_reconcile_agent_is_idempotent_when_default_already_in_spec() -> None:
    """spec already has the default URL in mcp_servers; POST body must have exactly one entry."""
    spec = _agent_spec(mcp_servers=[{"name": "daimon-mcp", "type": "url", "url": _DEFAULT_MCP_URL}])
    router = _router_with_agents([])
    created_payload: dict[str, Any] = {}

    def on_create(req: httpx.Request, _m: object) -> httpx.Response:
        created_payload.update(json.loads(req.content))
        return httpx.Response(
            200,
            json=_tagged_agent(id_="ag_new", name=spec.name, tenant_id=TENANT_ID),
        )

    router.add("POST", r"/v1/agents", on_create)
    client = build_fake_anthropic_http(router.dispatch)

    outcome = await _reconcile_agent(client, spec, public_url=_DEFAULT_MCP_URL)
    assert outcome.action is Action.CREATED, "create path must fire when no MA match"
    mcp_servers = created_payload.get("mcp_servers", [])
    assert len(mcp_servers) == 1, (
        f"mcp_servers must have exactly one entry (no duplicate); got {mcp_servers!r}"
    )
    assert mcp_servers[0]["url"] == _DEFAULT_MCP_URL, (
        "the single mcp_servers entry must be the default URL"
    )
    tools = created_payload.get("tools") or []
    mcp_toolsets = [
        t
        for t in tools
        if t.get("type") == "mcp_toolset" and t.get("mcp_server_name") == "daimon-mcp"
    ]
    assert len(mcp_toolsets) == 1, (
        f"POST body must contain exactly one daimon-mcp mcp_toolset; got {tools!r}"
    )


async def test_reconcile_agent_stamps_daimon_account_when_provided() -> None:
    """account_id passed → POST body metadata must include daimon_account=str(account_id)."""
    spec = _agent_spec()
    account_id = uuid.UUID("11111111-2222-3333-4444-555555555555")
    router = _router_with_agents([])
    created_payload: dict[str, Any] = {}

    def on_create(req: httpx.Request, _m: object) -> httpx.Response:
        created_payload.update(json.loads(req.content))
        return httpx.Response(
            200,
            json=_tagged_agent(id_="ag_acct", name=spec.name, tenant_id=TENANT_ID),
        )

    router.add("POST", r"/v1/agents", on_create)
    client = build_fake_anthropic_http(router.dispatch)

    outcome = await _reconcile_agent(client, spec, account_id=account_id)
    assert outcome.action is Action.CREATED
    metadata = created_payload.get("metadata")
    assert metadata is not None, "POST body must contain metadata"
    assert metadata.get(MA_METADATA_KEY_ACCOUNT) == str(account_id), (
        "account_id must be stamped as daimon_account on MA metadata (per-user roster)"
    )
    assert metadata.get(MA_METADATA_KEY_TENANT) == str(TENANT_ID)
    assert metadata.get(MA_METADATA_KEY_NAME) == spec.name


async def test_reconcile_agent_omits_daimon_account_when_not_provided() -> None:
    """account_id absent (default None) → POST body metadata must NOT contain daimon_account."""
    spec = _agent_spec()
    router = _router_with_agents([])
    created_payload: dict[str, Any] = {}

    def on_create(req: httpx.Request, _m: object) -> httpx.Response:
        created_payload.update(json.loads(req.content))
        return httpx.Response(
            200,
            json=_tagged_agent(id_="ag_noacct", name=spec.name, tenant_id=TENANT_ID),
        )

    router.add("POST", r"/v1/agents", on_create)
    client = build_fake_anthropic_http(router.dispatch)

    await _reconcile_agent(client, spec)
    metadata = created_payload.get("metadata", {})
    assert MA_METADATA_KEY_ACCOUNT not in metadata, (
        "no account_id → no daimon_account stamp (seeded-default 'everyone's agent' semantics)"
    )


async def test_reconcile_agent_does_not_duplicate_mcp_toolset_when_already_in_spec() -> None:
    """spec already has a daimon-mcp mcp_toolset; reconcile must not add a duplicate."""
    spec = AgentSpec(
        name="daimon",
        model="claude-sonnet-4-6",
        system="You are daimon.",
        tools=[
            {"type": "agent_toolset_20260401", "configs": [{"name": "bash"}]},
            {"type": "mcp_toolset", "mcp_server_name": "daimon-mcp"},
        ],
        skills=[],
        mcp_servers=[{"name": "daimon-mcp", "type": "url", "url": _DEFAULT_MCP_URL}],
    )
    router = _router_with_agents([])
    created_payload: dict[str, Any] = {}

    def on_create(req: httpx.Request, _m: object) -> httpx.Response:
        created_payload.update(json.loads(req.content))
        return httpx.Response(
            200,
            json=_tagged_agent(id_="ag_idem", name=spec.name, tenant_id=TENANT_ID),
        )

    router.add("POST", r"/v1/agents", on_create)
    client = build_fake_anthropic_http(router.dispatch)
    await _reconcile_agent(client, spec, public_url=_DEFAULT_MCP_URL)
    tools = created_payload.get("tools") or []
    mcp_toolsets = [
        t
        for t in tools
        if t.get("type") == "mcp_toolset" and t.get("mcp_server_name") == "daimon-mcp"
    ]
    assert len(mcp_toolsets) == 1, (
        f"reconcile must not duplicate the daimon-mcp mcp_toolset; got {tools!r}"
    )


async def test_reconcile_agent_archives_duplicates_keeps_canonical(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """R5 dedup: when MA returns multiple agents with the same daimon_name,
    the canonical match (max created_at) is updated and the duplicates are
    archived inline. Without this, the duplicates accumulate forever — the
    smoke run found two live daimon agents in the staging tenant
    (2026-05-21).
    """
    spec = _agent_spec()
    archived: list[str] = []
    canonical = _tagged_agent(
        id_="ag_canonical",
        name=spec.name,
        tenant_id=TENANT_ID,
        created_at="2026-05-20T17:58:05Z",
    )
    duplicate = _tagged_agent(
        id_="ag_dup",
        name=spec.name,
        tenant_id=TENANT_ID,
        created_at="2026-05-17T22:39:01Z",
    )
    router = _router_with_agents([canonical, duplicate])

    def on_canonical_update(req: httpx.Request, _m: object) -> httpx.Response:
        return httpx.Response(
            200,
            json=_tagged_agent(
                id_="ag_canonical",
                name=spec.name,
                tenant_id=TENANT_ID,
                version=2,
                created_at="2026-05-20T17:58:05Z",
            ),
        )

    def on_dup_archive(req: httpx.Request, _m: object) -> httpx.Response:
        archived.append("ag_dup")
        return httpx.Response(
            200,
            json=_tagged_agent(
                id_="ag_dup", name=spec.name, tenant_id=TENANT_ID, created_at="2026-05-17T22:39:01Z"
            ),
        )

    router.add("POST", r"/v1/agents/ag_canonical$", on_canonical_update)
    router.add("POST", r"/v1/agents/ag_dup/archive", on_dup_archive)
    client = build_fake_anthropic_http(router.dispatch)

    outcome = await _reconcile_agent(client, spec, sessions=db_session_factory)
    assert outcome.action is Action.UPDATED, (
        "canonical (max created_at) is updated, not the duplicate"
    )
    assert outcome.anthropic_id == "ag_canonical"
    assert archived == ["ag_dup"], (
        "the duplicate must be archived inline by reconcile, not left for the sweep "
        "(sweep can't tell duplicates apart by name)"
    )


async def test_reconcile_agent_dry_run_does_not_archive_duplicates(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """Dedup respects dry_run — no MA writes happen on a dry-run apply."""
    spec = _agent_spec()
    archived: list[str] = []
    canonical = _tagged_agent(
        id_="ag_canonical",
        name=spec.name,
        tenant_id=TENANT_ID,
        created_at="2026-05-20T17:58:05Z",
    )
    duplicate = _tagged_agent(
        id_="ag_dup",
        name=spec.name,
        tenant_id=TENANT_ID,
        created_at="2026-05-17T22:39:01Z",
    )
    router = _router_with_agents([canonical, duplicate])

    def fail_if_called(req: httpx.Request, _m: object) -> httpx.Response:
        archived.append("called")
        return httpx.Response(500)

    router.add("POST", r"/v1/agents/ag_dup/archive", fail_if_called)
    client = build_fake_anthropic_http(router.dispatch)

    outcome = await _reconcile_agent(client, spec, dry_run=True, sessions=db_session_factory)
    assert outcome.action is Action.UPDATED
    assert archived == [], "dry_run must not archive duplicates"


async def test_reconcile_agent_without_a_database_stops_before_it_clears_a_duplicate() -> None:
    """Whether a duplicate answers for a Space can't be asked then, so nothing is sent."""
    agents = [
        _tagged_agent(id_=id_, name="daimon", tenant_id=TENANT_ID, created_at=created_at)
        for id_, created_at in (
            ("ag_canonical", "2026-05-20T17:58:05Z"),
            ("ag_dup", "2026-05-17T22:39:01Z"),
        )
    ]
    sent: list[tuple[str, str]] = []

    def respond(request: httpx.Request) -> httpx.Response:
        sent.append((request.method, request.url.path))
        return list_response(agents)

    with pytest.raises(DefaultsError) as stopped:
        await _reconcile_agent(build_fake_anthropic_http(respond), _agent_spec())

    assert str(stopped.value) == "duplicate agents need a database to be cleaned up"
    assert sent == [("GET", "/v1/agents")], "no archive and no update"


async def test_reconcile_agent_returns_skipped_when_spec_hash_matches() -> None:
    """L13 idempotency: when MA's metadata already carries the daimon_spec_hash
    that the current spec would compute, reconcile must short-circuit to
    SKIPPED without calling agents.update. Without this the version bumps
    on every defaults apply, which runs on every scheduler boot.
    """
    from daimon.core.defaults.metadata import compute_spec_fingerprint
    from daimon.core.specs import dump_agent_spec

    spec = _agent_spec()
    # reconcile folds the credential-guidance block into system before hashing,
    # so the expected hash must be computed from the guidance-applied spec —
    # mirror that transformation here or the SKIPPED short-circuit never fires.
    hashed_spec = spec.model_copy(update={"system": apply_credential_guidance(spec.system or "")})
    expected_hash = compute_spec_fingerprint(
        {
            "spec": dump_agent_spec(hashed_spec, mode="json"),
            "skills": [],
            "account_id": None,
        }
    )

    existing = ma_agent(
        id="ag_existing",
        name=spec.name,
        model="claude-opus-4-7",
        tenant_id=TENANT_ID,
        metadata={"daimon_managed": "true", "daimon_spec_hash": expected_hash},
    ).model_dump(mode="json")

    update_called = False

    def fail_if_update_called(req: httpx.Request, _m: object) -> httpx.Response:
        nonlocal update_called
        update_called = True
        return httpx.Response(500)

    router = _router_with_agents([existing])
    router.add("POST", r"/v1/agents/ag_existing$", fail_if_update_called)
    client = build_fake_anthropic_http(router.dispatch)

    outcome = await _reconcile_agent(client, spec)
    assert outcome.action is Action.SKIPPED, (
        "matching spec_hash must short-circuit reconcile to SKIPPED"
    )
    assert outcome.anthropic_id == "ag_existing"
    assert not update_called, "agents.update must NOT have been called"


async def test_reconcile_agent_preserves_user_attached_mcp_on_update() -> None:
    """Bug #12: an external MCP attached directly to the daimon agent (e.g.
    via SDK) must survive `defaults apply`. Before the fix, reconcile sent
    only the YAML-spec entries (plus the merged daimon-mcp), wiping any
    user additions on MA.

    Live repro: smoke #30 (2026-05-21 20:07Z) — attached context7 MCP,
    ran `daimon defaults apply`, context7 entry was gone.
    """
    spec = _agent_spec()  # spec has no mcp_servers, no skills

    existing = ma_agent(
        id="ag_existing",
        name=spec.name,
        model="claude-opus-4-7",
        tenant_id=TENANT_ID,
        tools=[
            {
                "type": "mcp_toolset",
                "mcp_server_name": "context7-smoke",
                "configs": [],
                "default_config": {
                    "enabled": True,
                    "permission_policy": {"type": "always_allow"},
                },
            },
        ],
        mcp_servers=[
            {"name": "context7-smoke", "type": "url", "url": "https://ctx7.example/mcp"},
        ],
        skills=[
            {"skill_id": "sk_external", "type": "custom", "version": "1"},
        ],
        version=2,
    ).model_dump(mode="json")

    router = _router_with_agents([existing])
    updated_payload: dict[str, Any] = {}

    def on_update(req: httpx.Request, _m: object) -> httpx.Response:
        updated_payload.update(json.loads(req.content))
        return httpx.Response(
            200,
            json=_tagged_agent(id_="ag_existing", name=spec.name, tenant_id=TENANT_ID, version=3),
        )

    router.add("POST", r"/v1/agents/ag_existing$", on_update)
    client = build_fake_anthropic_http(router.dispatch)

    outcome = await _reconcile_agent(client, spec, public_url=_DEFAULT_MCP_URL)
    assert outcome.action is Action.UPDATED

    sent_mcp = updated_payload.get("mcp_servers", [])
    names = [m.get("name") for m in sent_mcp]
    assert "context7-smoke" in names, (
        f"user-attached MCP must be preserved on update; got mcp_servers={sent_mcp!r}"
    )
    assert "daimon-mcp" in names, (
        f"default daimon-mcp must still be merged when public_url is set; got {sent_mcp!r}"
    )

    sent_skills = updated_payload.get("skills", [])
    skill_ids = [s.get("skill_id") for s in sent_skills]
    assert "sk_external" in skill_ids, (
        f"user-pinned external skill must be preserved on update; got skills={sent_skills!r}"
    )

    sent_tools = updated_payload.get("tools", [])
    toolset_names = [t.get("mcp_server_name") for t in sent_tools if t.get("type") == "mcp_toolset"]
    assert "context7-smoke" in toolset_names, (
        f"user's external mcp_toolset must be preserved; got tools={sent_tools!r}"
    )
    assert "daimon-mcp" in toolset_names, (
        f"default daimon-mcp toolset must still be merged; got tools={sent_tools!r}"
    )


async def test_reconcile_agent_spec_wins_on_mcp_name_collision() -> None:
    """When YAML spec and MA both declare an mcp_server with the same name,
    the spec's entry wins (daimon is authoritative for what it seeds — a
    URL drift from a stale MA entry must be overwritten, not preserved).
    """
    drifted_url = "https://stale.example/mcp"
    spec = _agent_spec()  # spec has no explicit mcp_servers; daimon-mcp is merged in via public_url
    existing = ma_agent(
        id="ag_existing",
        name=spec.name,
        model="claude-opus-4-7",
        tenant_id=TENANT_ID,
        tools=[
            {
                "type": "mcp_toolset",
                "mcp_server_name": "daimon-mcp",
                "configs": [],
                "default_config": {
                    "enabled": True,
                    "permission_policy": {"type": "always_allow"},
                },
            },
        ],
        mcp_servers=[
            {"name": "daimon-mcp", "type": "url", "url": drifted_url},
        ],
    ).model_dump(mode="json")

    router = _router_with_agents([existing])
    updated_payload: dict[str, Any] = {}

    def on_update(req: httpx.Request, _m: object) -> httpx.Response:
        updated_payload.update(json.loads(req.content))
        return httpx.Response(
            200,
            json=_tagged_agent(id_="ag_existing", name=spec.name, tenant_id=TENANT_ID, version=2),
        )

    router.add("POST", r"/v1/agents/ag_existing$", on_update)
    client = build_fake_anthropic_http(router.dispatch)

    await _reconcile_agent(client, spec, public_url=_DEFAULT_MCP_URL)
    sent_mcp = updated_payload.get("mcp_servers", [])
    daimon_entries = [m for m in sent_mcp if m.get("name") == "daimon-mcp"]
    assert len(daimon_entries) == 1, (
        f"exactly one daimon-mcp entry expected (no dup); got {sent_mcp!r}"
    )
    assert daimon_entries[0]["url"] == _DEFAULT_MCP_URL, (
        f"spec URL must win on name collision (stale MA URL must be overwritten); got {sent_mcp!r}"
    )


async def test_reconcile_agent_updates_when_spec_hash_mismatch() -> None:
    """When the existing daimon_spec_hash differs (or is absent), reconcile
    falls through to the normal UPDATE path. Verifies the SKIPPED branch
    only fires on a real match.
    """
    spec = _agent_spec()
    router = _router_with_agents(
        [
            ma_agent(
                id="ag_existing",
                name=spec.name,
                model="claude-opus-4-7",
                tenant_id=TENANT_ID,
                metadata={"daimon_managed": "true", "daimon_spec_hash": "stale" + "0" * 11},
            ).model_dump(mode="json")
        ]
    )

    def on_update(req: httpx.Request, _m: object) -> httpx.Response:
        return httpx.Response(
            200, json=_tagged_agent(id_="ag_existing", name=spec.name, tenant_id=TENANT_ID)
        )

    router.add("POST", r"/v1/agents/ag_existing$", on_update)
    client = build_fake_anthropic_http(router.dispatch)

    outcome = await _reconcile_agent(client, spec)
    assert outcome.action is Action.UPDATED, "stale hash must fall through to UPDATE"


async def test_reconcile_agent_injects_credential_guidance_into_system_on_create() -> None:
    """The agent's pushed system prompt must carry the credential-guidance block
    so the agent knows where its secrets live (env file) vs MCP vault auth, and
    stops hallucinating "no key" / hunting for non-existent MCP keys. The block
    is prepended; the YAML-authored body is preserved beneath it.
    """
    spec = _agent_spec()  # system="You are daimon."
    router = _router_with_agents([])
    created_payload: dict[str, Any] = {}

    def on_create(req: httpx.Request, _m: object) -> httpx.Response:
        created_payload.update(json.loads(req.content))
        return httpx.Response(
            200,
            json=_tagged_agent(id_="ag_new", name=spec.name, tenant_id=TENANT_ID),
        )

    router.add("POST", r"/v1/agents", on_create)
    client = build_fake_anthropic_http(router.dispatch)

    outcome = await _reconcile_agent(client, spec)
    assert outcome.action is Action.CREATED
    system = created_payload.get("system")
    assert system is not None, "POST body must contain system"
    assert CREDENTIAL_GUIDANCE_BLOCK in system, (
        "reconcile must inject the credential-guidance block into the pushed system prompt"
    )
    assert system.index("You are daimon.") < system.index(CREDENTIAL_GUIDANCE_BLOCK), (
        "the YAML-authored system body must be preserved above the guidance block"
    )


async def test_reconcile_agent_leaves_the_memory_store_out_of_the_guidance_when_memory_is_off() -> (
    None
):
    """An agent with memory off gets guidance that omits its store."""
    spec = _agent_spec().model_copy(
        update={
            "features": {
                "memory_shared": "off",
                "memory_personal": "off",
                "memory_channel": "off",
            }
        }
    )
    router = _router_with_agents([])
    created_payload: dict[str, Any] = {}

    def on_create(req: httpx.Request, _m: object) -> httpx.Response:
        created_payload.update(json.loads(req.content))
        return httpx.Response(
            200, json=_tagged_agent(id_="ag_new", name=spec.name, tenant_id=TENANT_ID)
        )

    router.add("POST", r"/v1/agents", on_create)

    await _reconcile_agent(build_fake_anthropic_http(router.dispatch), spec)

    system = created_payload["system"]
    assert "/mnt/memory" not in system and "/mnt/session/uploads" in system


async def test_a_new_agent_gets_guidance_without_memory_when_workspace_memory_is_on(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    """An enabled workspace memory setting does not add memory to a new agent's guidance."""
    from daimon.core.features.snapshot import CACHE
    from daimon.core.stores.domain import FeatureTarget
    from daimon.core.stores.feature_values import set_feature_value
    from daimon.testing.factories import make_tenant

    tenant = await make_tenant(db_session)
    for key in ("memory_shared", "memory_personal", "memory_channel"):
        await set_feature_value(
            db_session,
            tenant_id=tenant.id,
            target=FeatureTarget("workspace"),
            key=key,
            value="on",
            locked=False,
            set_by=None,
            surface="web",
        )
    await db_session.commit()
    CACHE.clear()
    spec = _agent_spec()
    router = _router_with_agents([])
    created_payload: dict[str, Any] = {}

    def on_create(req: httpx.Request, _m: object) -> httpx.Response:
        created_payload.update(json.loads(req.content))
        return httpx.Response(
            200, json=_tagged_agent(id_="ag_new", name=spec.name, tenant_id=tenant.id)
        )

    router.add("POST", r"/v1/agents", on_create)

    await reconcile_agent(
        build_fake_anthropic_http(router.dispatch),
        spec,
        tenant_id=tenant.id,
        dry_run=False,
        settings=None,
        sessions=db_session_factory,
    )

    system = created_payload["system"]
    assert "/mnt/memory" not in system and "/mnt/session/uploads" in system


@pytest.mark.parametrize("dry_run", [False, True], ids=["apply", "dry run"])
@pytest.mark.parametrize(
    ("readable", "archived", "error"),
    [
        (
            True,
            ["ag_middle"],
            "Kept a second agent named daimon: the Space 'Acme' uses it. Change the Space's "
            "agent, then restart Daimon.",
        ),
        (
            False,
            [],
            "Kept a second agent named daimon: the access settings could not be read, so a Space "
            "may use it. Fix them, then restart Daimon.",
        ),
    ],
    ids=["a Space reaches the oldest", "unreadable settings"],
)
async def test_reconcile_agent_keeps_a_duplicate_a_space_may_reach(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    dry_run: bool,
    readable: bool,
    archived: list[str],
    error: str,
) -> None:
    """The Space names `default`, which the marked `daimon` answers, not the two newer ones a
    team made. A dry run reports what the apply does and archives nothing."""
    tenant = await make_tenant(db_session)
    if readable:
        await save_space_agents(db_session, tenant_id=tenant.id, agents={"Acme": "default"})
    else:
        await save_unreadable_policy(db_session, tenant_id=tenant.id)
    await db_session.commit()
    state, sent = FakeMAState(), list[str]()
    for id_, year, metadata in (
        ("ag_newest", 2026, {}),
        ("ag_middle", 2025, {}),
        ("ag_oldest", 2024, {MA_METADATA_KEY_MANAGED: "true"}),
    ):
        state.agents[id_] = ma_agent(
            id=id_,
            name="daimon",
            tenant_id=tenant.id,
            metadata=metadata,
            created_at=datetime(year, 1, 1, tzinfo=UTC),
        ).model_dump(mode="json")
    crud = make_fake_ma_handler(state)

    def respond(request: httpx.Request) -> httpx.Response:
        if request.url.path.endswith("/archive"):
            id_ = request.url.path.split("/")[3]
            sent.append(id_)
            del state.agents[id_]
            return make_archive_agent_handler()(request)
        return crud(request)

    cleared: list[ResourceOutcome] = []
    outcome = await reconcile_agent(
        build_fake_anthropic_http(respond),
        AgentSpec(name="daimon", model="claude-sonnet-4-6"),
        tenant_id=tenant.id,
        dry_run=dry_run,
        on_duplicate_archived=cleared.append,
        sessions=db_session_factory,
        settings=None,
    )

    assert (outcome.action, outcome.error) == (Action.UPDATED, error)
    assert cleared == [
        ResourceOutcome(kind="agent", name="daimon", action=Action.ARCHIVED, anthropic_id=id_)
        for id_ in archived
    ]
    assert sent == ([] if dry_run else archived)


async def test_reconcile_agent_archives_a_duplicate_once_the_kept_agent_answers_its_space(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    """The first apply marks the newest `daimon` as Daimon's own, so from then on that one
    answers the Space's `default`, and the next dry run and apply let the older one go."""
    tenant = await make_tenant(db_session)
    await save_space_agents(db_session, tenant_id=tenant.id, agents={"Acme": "default"})
    await db_session.commit()
    state, sent = FakeMAState(), list[str]()
    for id_, year, metadata in (
        ("ag_newest", 2026, {}),
        ("ag_oldest", 2024, {MA_METADATA_KEY_MANAGED: "true"}),
    ):
        state.agents[id_] = ma_agent(
            id=id_,
            name="daimon",
            tenant_id=tenant.id,
            metadata=metadata,
            created_at=datetime(year, 1, 1, tzinfo=UTC),
        ).model_dump(mode="json")
    crud = make_fake_ma_handler(state)

    def respond(request: httpx.Request) -> httpx.Response:
        if request.url.path.endswith("/archive"):
            sent.append(request.url.path)
            return make_archive_agent_handler()(request)
        return crud(request)

    client = build_fake_anthropic_http(respond)

    async def run(*, dry_run: bool) -> list[ResourceOutcome]:
        rows: list[ResourceOutcome] = []
        kept = await reconcile_agent(
            client,
            AgentSpec(name="daimon", model="claude-sonnet-4-6"),
            tenant_id=tenant.id,
            dry_run=dry_run,
            on_duplicate_archived=rows.append,
            sessions=db_session_factory,
            settings=None,
        )
        return [*rows, kept]

    def row(action: Action, id_: str, error: str | None = None) -> ResourceOutcome:
        return ResourceOutcome(
            kind="agent", name="daimon", action=action, anthropic_id=id_, error=error
        )

    assert await run(dry_run=False) == [
        row(
            Action.UPDATED,
            "ag_newest",
            "Kept a second agent named daimon: the Space 'Acme' uses it. Change the Space's "
            "agent, then restart Daimon.",
        )
    ]
    assert sent == []
    gone = [row(Action.ARCHIVED, "ag_oldest"), row(Action.SKIPPED, "ag_newest")]
    assert await run(dry_run=True) == gone
    assert sent == []
    assert await run(dry_run=False) == gone
    assert sent == ["/v1/agents/ag_oldest/archive"]


async def test_verification_reports_the_duplicate_an_apply_would_archive(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession], tmp_path: Path
) -> None:
    """The kept agent matches its file and is skipped; only the duplicate is out of step. The
    other archives here are an apply's own model check."""
    tenant = await make_tenant(db_session)
    await db_session.commit()
    (tmp_path / "agents").mkdir()
    (tmp_path / "agents" / "helper.yaml").write_text(
        "name: helper\nmodel: claude-sonnet-4-6\nsystem: hello\n"
    )
    state, sent = FakeMAState(), list[str]()
    crud = make_fake_ma_handler(state)

    def respond(request: httpx.Request) -> httpx.Response:
        if request.url.path.endswith("/archive"):
            sent.append(request.url.path)
            del state.agents[request.url.path.split("/")[3]]
            return make_archive_agent_handler()(request)
        return list_response([]) if request.url.path == "/v1/environments" else crud(request)

    client = build_fake_anthropic_http(respond)

    async def run(
        reconcile: Callable[..., Awaitable[ApplyReport]],
    ) -> tuple[list[tuple[str, str | None]], str]:
        report = await reconcile(
            client, db_session_factory, tmp_path, tenant_id=tenant.id, settings=None
        )
        return (
            [(o.action.value, o.anthropic_id) for o in report.agents],
            classify_verification(report).status,
        )

    await run(reconcile_tenant_defaults)
    [kept] = state.agents
    assert await run(verify_tenant_defaults) == ([("skipped", kept)], "in_sync")
    state.agents["ag_dup"] = {
        **state.agents[kept],
        "id": "ag_dup",
        "created_at": "2020-01-01T00:00:00Z",
    }

    both = [("archived", "ag_dup"), ("skipped", kept)]
    assert await run(verify_tenant_defaults) == (both, "diverged")
    assert "/v1/agents/ag_dup/archive" not in sent, "a dry run archives nothing"
    assert await run(reconcile_tenant_defaults) == (both, "diverged")
    assert sent.count("/v1/agents/ag_dup/archive") == 1
    assert await run(verify_tenant_defaults) == ([("skipped", kept)], "in_sync")


async def test_reconcile_agent_asks_about_each_duplicate_right_before_its_archive(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    """Someone archives the newest `helper` after the first duplicate went: the last one left
    answers the Space now, so it stays."""
    tenant = await make_tenant(db_session)
    await save_space_agents(db_session, tenant_id=tenant.id, agents={"Acme": "helper"})
    await db_session.commit()
    newest, older, oldest = (
        ma_agent(
            id=id_, name="helper", tenant_id=tenant.id, created_at=datetime(year, 1, 1, tzinfo=UTC)
        ).model_dump(mode="json")
        for id_, year in (("ag_newest", 2026), ("ag_older", 2025), ("ag_oldest", 2024))
    )
    steps: list[str] = []
    router = MARouter()

    def listed(_request: httpx.Request, _m: object) -> httpx.Response:
        steps.append("list")
        return list_response([oldest] if "archive ag_older" in steps else [newest, older, oldest])

    def archive(request: httpx.Request, m: re.Match[str]) -> httpx.Response:
        steps.append(f"archive {m.group(1)}")
        return make_archive_agent_handler()(request)

    router.add("GET", r"/v1/agents", listed)
    router.add("GET", r"/v1/agents/ag_newest", lambda _r, _m: httpx.Response(200, json=newest))
    router.add("POST", r"/v1/agents/ag_newest", lambda _r, _m: httpx.Response(200, json=newest))
    router.add("POST", r"/v1/agents/([^/]+)/archive", archive)

    with record_steps(db_session_factory, steps):
        outcome = await reconcile_agent(
            build_fake_anthropic_http(router.dispatch),
            AgentSpec(name="helper", model="claude-sonnet-4-6"),
            tenant_id=tenant.id,
            dry_run=False,
            sessions=db_session_factory,
            settings=None,
        )

    assert steps == [
        "list",
        *["policy read", "record read", "list"],  # before the update: `ag_older`
        *["policy read", "record read", "list"],  # and `ag_oldest`
        "tenant row lock",  # the kept agent's features
        *["policy read", "record read", "list", "archive ag_older"],
        *["policy read", "record read", "list"],  # `ag_oldest` stays
    ]
    assert outcome.error == (
        "Kept a second agent named helper: the Space 'Acme' uses it. Change the Space's agent, "
        "then restart Daimon."
    )


async def test_reconcile_agent_dedup_skips_archive_when_duplicate_account_differs(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """Defense in depth: when canonical and duplicate carry different daimon_account
    values, the duplicate must NOT be archived — only a warning is emitted. Cross-account
    archive would be cross-owner data loss.
    """
    spec = _agent_spec()
    account_a = uuid.UUID("aaaaaaaa-0000-0000-0000-000000000001")
    account_b = uuid.UUID("bbbbbbbb-0000-0000-0000-000000000002")
    archive_calls: list[str] = []

    canonical = _tagged_agent(
        id_="ag_canonical",
        name=spec.name,
        tenant_id=TENANT_ID,
        account_id=account_a,
        created_at="2026-05-20T17:58:05Z",
    )
    duplicate = _tagged_agent(
        id_="ag_dup_b",
        name=spec.name,
        tenant_id=TENANT_ID,
        account_id=account_b,
        created_at="2026-05-17T22:39:01Z",
    )
    router = _router_with_agents([canonical, duplicate])

    def on_canonical_update(req: httpx.Request, _m: object) -> httpx.Response:
        return httpx.Response(
            200,
            json=_tagged_agent(
                id_="ag_canonical",
                name=spec.name,
                tenant_id=TENANT_ID,
                account_id=account_a,
                version=2,
                created_at="2026-05-20T17:58:05Z",
            ),
        )

    def on_dup_archive(req: httpx.Request, _m: object) -> httpx.Response:
        archive_calls.append("ag_dup_b")
        return httpx.Response(200, json=duplicate)

    router.add("POST", r"/v1/agents/ag_canonical$", on_canonical_update)
    router.add("POST", r"/v1/agents/ag_dup_b/archive", on_dup_archive)
    client = build_fake_anthropic_http(router.dispatch)

    outcome = await _reconcile_agent(client, spec, sessions=db_session_factory)
    assert outcome.action is Action.UPDATED, (
        "reconcile must complete normally (canonical is updated)"
    )
    assert outcome.anthropic_id == "ag_canonical"
    assert archive_calls == [], (
        "cross-account duplicate must NOT be archived — daimon_account differs from canonical's"
    )


async def test_reconcile_agent_dedup_archives_duplicate_when_account_matches(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """Same-account dedup: when both canonical and duplicate carry the same daimon_account,
    the duplicate IS archived (existing R5 behaviour must remain unbroken).
    """
    spec = _agent_spec()
    account_a = uuid.UUID("aaaaaaaa-0000-0000-0000-000000000001")
    archive_calls: list[str] = []

    canonical = _tagged_agent(
        id_="ag_canonical",
        name=spec.name,
        tenant_id=TENANT_ID,
        account_id=account_a,
        created_at="2026-05-20T17:58:05Z",
    )
    duplicate = _tagged_agent(
        id_="ag_dup_same",
        name=spec.name,
        tenant_id=TENANT_ID,
        account_id=account_a,
        created_at="2026-05-17T22:39:01Z",
    )
    router = _router_with_agents([canonical, duplicate])

    def on_canonical_update(req: httpx.Request, _m: object) -> httpx.Response:
        return httpx.Response(
            200,
            json=_tagged_agent(
                id_="ag_canonical",
                name=spec.name,
                tenant_id=TENANT_ID,
                account_id=account_a,
                version=2,
                created_at="2026-05-20T17:58:05Z",
            ),
        )

    def on_dup_archive(req: httpx.Request, _m: object) -> httpx.Response:
        archive_calls.append("ag_dup_same")
        return httpx.Response(200, json=duplicate)

    router.add("POST", r"/v1/agents/ag_canonical$", on_canonical_update)
    router.add("POST", r"/v1/agents/ag_dup_same/archive", on_dup_archive)
    client = build_fake_anthropic_http(router.dispatch)

    outcome = await _reconcile_agent(client, spec, sessions=db_session_factory)
    assert outcome.action is Action.UPDATED, (
        "canonical (max created_at) is updated, not the duplicate"
    )
    assert outcome.anthropic_id == "ag_canonical"
    assert archive_calls == ["ag_dup_same"], (
        "same-account duplicate must be archived (R5 dedup unbroken)"
    )


async def test_reconcile_agent_bypasses_skipped_and_repairs_corrupted_daimon_mcp() -> None:
    """When MA carries a daimon-mcp entry with a foreign URL, reconcile must
    proceed to Action.UPDATED even when daimon_spec_hash matches — the L13 short-
    circuit must be bypassed. The update body must contain exactly one daimon-mcp
    entry whose url equals public_url (the canonical entry).
    """
    from daimon.core.defaults.mcp_merge import merge_default_mcp_server, merge_default_mcp_toolset
    from daimon.core.defaults.metadata import compute_spec_fingerprint
    from daimon.core.specs import dump_agent_spec

    spec = _agent_spec()
    # Mirror reconcile_agent's own hash computation (reconcile_agents.py:64-117):
    # apply credential guidance, then merge defaults (public_url present), then hash.
    guided = spec.model_copy(update={"system": apply_credential_guidance(spec.system or "")})
    merged_mcp = merge_default_mcp_server(guided.mcp_servers, _DEFAULT_MCP_URL)
    merged_tools = merge_default_mcp_toolset(guided.tools, _DEFAULT_MCP_URL)
    update: dict[str, object] = {}
    if merged_mcp is not guided.mcp_servers:
        update["mcp_servers"] = merged_mcp
    if merged_tools is not guided.tools:
        update["tools"] = merged_tools
    if update:
        guided = guided.model_copy(update=update)
    expected_hash = compute_spec_fingerprint(
        {
            "spec": dump_agent_spec(guided, mode="json"),
            "skills": [],
            "account_id": None,
        }
    )

    # Build the MA-side agent: hash matches, but mcp_servers carries a corrupted entry.
    corrupted_ma_agent = ma_agent(
        id="ag_corrupted",
        name=spec.name,
        model="claude-opus-4-7",
        tenant_id=TENANT_ID,
        metadata={"daimon_managed": "true", "daimon_spec_hash": expected_hash},
        mcp_servers=[{"name": "daimon-mcp", "type": "url", "url": _OTHER_MCP_URL}],
    ).model_dump(mode="json")

    router = _router_with_agents([corrupted_ma_agent])
    updated_payload: dict[str, Any] = {}

    def on_update(req: httpx.Request, _m: object) -> httpx.Response:
        updated_payload.update(json.loads(req.content))
        return httpx.Response(
            200,
            json=_tagged_agent(id_="ag_corrupted", name=spec.name, tenant_id=TENANT_ID, version=2),
        )

    router.add("POST", r"/v1/agents/ag_corrupted$", on_update)
    client = build_fake_anthropic_http(router.dispatch)

    outcome = await _reconcile_agent(client, spec, public_url=_DEFAULT_MCP_URL)
    assert outcome.action is Action.UPDATED, (
        "corrupted daimon-mcp entry must bypass the L13 SKIPPED short-circuit"
    )
    mcp_servers = updated_payload.get("mcp_servers") or []
    daimon_entries = [s for s in mcp_servers if s.get("name") == "daimon-mcp"]
    assert len(daimon_entries) == 1, (
        "update body must contain exactly one daimon-mcp entry after repair"
    )
    assert daimon_entries[0].get("url") == _DEFAULT_MCP_URL, (
        "the repaired daimon-mcp entry must carry the canonical public_url"
    )


async def test_reconcile_agent_stays_skipped_when_hash_matches_and_mcp_healthy() -> None:
    """No-churn companion: when MA carries the matching spec hash AND healthy
    mcp_servers (no corrupted daimon-mcp), reconcile must return Action.SKIPPED
    and make zero update calls.
    """
    from daimon.core.defaults.mcp_merge import merge_default_mcp_server, merge_default_mcp_toolset
    from daimon.core.defaults.metadata import compute_spec_fingerprint
    from daimon.core.specs import dump_agent_spec

    spec = _agent_spec()
    # Mirror reconcile_agent's hash computation (same as repair test above).
    guided = spec.model_copy(update={"system": apply_credential_guidance(spec.system or "")})
    merged_mcp = merge_default_mcp_server(guided.mcp_servers, _DEFAULT_MCP_URL)
    merged_tools = merge_default_mcp_toolset(guided.tools, _DEFAULT_MCP_URL)
    update: dict[str, object] = {}
    if merged_mcp is not guided.mcp_servers:
        update["mcp_servers"] = merged_mcp
    if merged_tools is not guided.tools:
        update["tools"] = merged_tools
    if update:
        guided = guided.model_copy(update=update)
    expected_hash = compute_spec_fingerprint(
        {
            "spec": dump_agent_spec(guided, mode="json"),
            "skills": [],
            "account_id": None,
        }
    )

    healthy_ma_agent = ma_agent(
        id="ag_healthy",
        name=spec.name,
        model="claude-opus-4-7",
        tenant_id=TENANT_ID,
        metadata={"daimon_managed": "true", "daimon_spec_hash": expected_hash},
        mcp_servers=[{"name": "daimon-mcp", "type": "url", "url": _DEFAULT_MCP_URL}],
    ).model_dump(mode="json")

    update_called = False

    def fail_if_update_called(req: httpx.Request, _m: object) -> httpx.Response:
        nonlocal update_called
        update_called = True
        return httpx.Response(500)

    router = _router_with_agents([healthy_ma_agent])
    router.add("POST", r"/v1/agents/ag_healthy$", fail_if_update_called)
    client = build_fake_anthropic_http(router.dispatch)

    outcome = await _reconcile_agent(client, spec, public_url=_DEFAULT_MCP_URL)
    assert outcome.action is Action.SKIPPED, (
        "matching hash + healthy mcp_servers must short-circuit to SKIPPED (no perpetual churn)"
    )
    assert outcome.anthropic_id == "ag_healthy"
    assert not update_called, "agents.update must NOT have been called for healthy agent"


@pytest.mark.parametrize("reserved_pair_disappears", [False, True])
async def test_reconcile_agent_retries_once_on_version_conflict(
    reserved_pair_disappears: bool,
) -> None:
    """SYNC-03: reconcile_agent retries once via update_agent_with_version_retry
    on an MA 409 version conflict instead of failing the sync (Pitfall 2): the
    retried update's mcp_servers/skills must reflect the SECOND retrieve, not
    the first, so a concurrent writer's changes aren't dropped or duplicated.
    """
    door_pair = {"name": "orchard-ledger", "type": "url", "url": "https://orchard.example/mcp"}
    spec = _agent_spec(mcp_servers=[door_pair]) if reserved_pair_disappears else _agent_spec()
    first_agent = _tagged_agent(id_="ag_conflict", name=spec.name, tenant_id=TENANT_ID, version=2)
    if reserved_pair_disappears:
        first_agent["mcp_servers"] = [door_pair]
    # The second retrieve (post-conflict) reflects a concurrent writer's
    # attached MCP server that the first ma_match read never saw.
    second_agent = {
        **_tagged_agent(id_="ag_conflict", name=spec.name, tenant_id=TENANT_ID, version=3),
        "mcp_servers": []
        if reserved_pair_disappears
        else [{"name": "concurrent-mcp", "type": "url", "url": "https://concurrent.example/mcp"}],
    }
    second_agent["metadata"]["daimon_isolated"] = "true"  # also the concurrent writer's

    retrieve_count = 0
    update_count = 0
    updated_payload: dict[str, Any] = {}

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal retrieve_count, update_count
        if request.method == "GET" and request.url.path == "/v1/agents":
            return httpx.Response(200, json={"data": [first_agent], "next_page": None})
        if request.method == "GET" and request.url.path == "/v1/agents/ag_conflict":
            retrieve_count += 1
            return httpx.Response(200, json=first_agent if retrieve_count == 1 else second_agent)
        if request.method == "POST" and request.url.path == "/v1/agents/ag_conflict":
            update_count += 1
            if update_count == 1:
                return httpx.Response(
                    409,
                    json={
                        "type": "error",
                        "error": {
                            "type": "invalid_request_error",
                            "message": (
                                "Concurrent modification detected. "
                                "Please fetch the latest version and retry."
                            ),
                        },
                    },
                )
            updated_payload.update(json.loads(request.content))
            return httpx.Response(
                200,
                json=_tagged_agent(
                    id_="ag_conflict", name=spec.name, tenant_id=TENANT_ID, version=4
                ),
            )
        raise AssertionError(f"unexpected request: {request.method} {request.url.path}")

    # max_retries=0: the SDK auto-retries 409 by default; disable so
    # update_agent_with_version_retry's own retry logic is exercised in isolation.
    no_retry_client = AsyncAnthropic(
        api_key="test",
        http_client=httpx.AsyncClient(
            transport=httpx.MockTransport(handler), base_url="https://api.anthropic.com"
        ),
        max_retries=0,
    )

    if reserved_pair_disappears:
        with pytest.raises(SpecError, match="People reach it as a connection"):
            await reconcile_agent(
                no_retry_client,
                spec,
                tenant_id=TENANT_ID,
                dry_run=False,
                managed=False,
                settings=door_settings("orchard-ledger"),
            )
        assert retrieve_count == 2 and update_count == 1
        return
    outcome = await _reconcile_agent(no_retry_client, spec)

    assert outcome.action is Action.UPDATED, "reconcile must succeed after the retry, not raise"
    assert outcome.anthropic_id == "ag_conflict"
    assert retrieve_count == 2, "beta.agents.retrieve must fire twice (initial + after conflict)"
    assert update_count == 2, "beta.agents.update must be attempted twice (conflict + retry)"
    sent_mcp = updated_payload.get("mcp_servers", [])
    names = [m.get("name") for m in sent_mcp]
    assert "concurrent-mcp" in names, (
        "retried merge must be recomputed against the SECOND retrieve — a concurrent writer's "
        f"MCP server must not be dropped; got mcp_servers={sent_mcp!r}"
    )
    assert updated_payload["metadata"]["daimon_isolated"] is None, (
        "only the second retrieve holds the mark, so the patch is built from that one"
    )


async def test_reconcile_agent_isolated_spec_gets_no_mcp_wiring_or_guidance() -> None:
    """T-21-02-D: an isolated spec must never gain the default daimon-mcp
    server or its matching mcp_toolset tool, even with public_url set —
    reconcile_agent must gate both merge calls on spec.isolated rather than
    relying on mcp_merge.py's own public_url-is-None early return."""
    spec = AgentSpec(
        name="reader",
        model="claude-sonnet-4-6",
        system="You are a reader agent.",
        tools=[{"type": "agent_toolset_20260401", "configs": [{"name": "bash"}]}],
        isolated=True,
    )
    router = _router_with_agents([])
    created_payload: dict[str, Any] = {}

    def on_create(req: httpx.Request, _m: object) -> httpx.Response:
        created_payload.update(json.loads(req.content))
        return httpx.Response(
            200,
            json=_tagged_agent(id_="ag_reader", name=spec.name, tenant_id=TENANT_ID),
        )

    router.add("POST", r"/v1/agents", on_create)
    client = build_fake_anthropic_http(router.dispatch)

    outcome = await _reconcile_agent(client, spec, public_url=_DEFAULT_MCP_URL)
    assert outcome.action is Action.CREATED

    mcp_servers = created_payload.get("mcp_servers")
    assert not mcp_servers, (
        "isolated spec's POST body must carry no mcp_servers entry, even with public_url set"
    )
    tool_types = [t.get("type") for t in created_payload.get("tools", [])]
    assert "mcp_toolset" not in tool_types, (
        "isolated spec's POST body must carry no mcp_toolset tool"
    )
    guidance_sentinel = CREDENTIAL_GUIDANCE_BLOCK.splitlines()[0]
    assert guidance_sentinel not in (created_payload.get("system") or ""), (
        "isolated spec's system must not gain the credential-guidance block — "
        "there is no MCP vault or mounted env file for it to describe"
    )


async def test_reconcile_agent_isolated_spec_stamps_daimon_isolated_metadata() -> None:
    """T-21-02-E: daimon_isolated must be stamped in MA metadata (the tool
    layer reads it back at session-create time, not the local spec object)."""
    spec = AgentSpec(name="reader", model="claude-sonnet-4-6", isolated=True)
    router = _router_with_agents([])
    created_payload: dict[str, Any] = {}

    def on_create(req: httpx.Request, _m: object) -> httpx.Response:
        created_payload.update(json.loads(req.content))
        return httpx.Response(
            200,
            json=_tagged_agent(id_="ag_reader2", name=spec.name, tenant_id=TENANT_ID),
        )

    router.add("POST", r"/v1/agents", on_create)
    client = build_fake_anthropic_http(router.dispatch)

    await _reconcile_agent(client, spec)

    assert created_payload["metadata"]["daimon_isolated"] == "true", (
        "reconcile must pass spec.isolated through to build_metadata"
    )


@pytest.mark.parametrize("already_written", [False, True], ids=["changed file", "left behind"])
async def test_reconcile_agent_removes_the_isolated_mark_with_the_setting(
    already_written: bool,
) -> None:
    """An update keeps a metadata key it leaves out, so the mark must be deleted by name. One
    that an earlier update left behind goes too, though the file has not changed since."""
    state = FakeMAState()
    client = build_fake_anthropic_http(make_fake_ma_handler(state))
    boxed = AgentSpec(name="reader", model="claude-sonnet-4-6", system="Read.", isolated=True)
    open_ = boxed.model_copy(update={"isolated": False})
    apply = partial(_reconcile_agent, client, public_url=_DEFAULT_MCP_URL)
    await apply(open_ if already_written else boxed)
    ((agent_id, agent),) = state.agents.items()
    held = cast(dict[str, str], agent["metadata"])
    if already_written:
        held["daimon_isolated"] = "true"
    else:
        assert held["daimon_isolated"] == "true"
    held["source_release"] = "v7"
    hash_before = held["daimon_spec_hash"]

    changed = await apply(open_)

    metadata = dict(cast(dict[str, str], state.agents[agent_id]["metadata"]))
    hash_after = metadata.pop("daimon_spec_hash")
    assert changed.action is Action.UPDATED
    assert metadata == {
        "daimon_tenant": "00000000-0000-0000-0000-000000000001",
        "daimon_name": "reader",
        "daimon_managed": "true",
        "source_release": "v7",
    }
    assert (hash_after == hash_before) is already_written, "only a changed file moves the hash"
    assert (await apply(open_)).action is Action.SKIPPED, "nothing is left to write"


async def test_reconcile_agent_follows_isolation_both_ways_under_one_hash() -> None:
    """With no connection of Daimon's own and the guidance off, an agent reads the same
    isolated or not, so its hash stays. The mark alone says that the file changed."""
    state = FakeMAState()
    client = build_fake_anthropic_http(make_fake_ma_handler(state))
    boxed = AgentSpec(
        name="analyst",
        model="claude-sonnet-4-6",
        system="Read.",
        isolated=True,
        features={"guidance": "off"},
    )
    open_ = boxed.model_copy(update={"isolated": False})
    open_metadata = {
        "daimon_tenant": "00000000-0000-0000-0000-000000000001",
        "daimon_name": "analyst",
        "daimon_managed": "true",
    }
    isolated_metadata = {**open_metadata, "daimon_isolated": "true"}

    def held() -> tuple[dict[str, str], str]:
        (agent,) = state.agents.values()
        metadata = dict(cast(dict[str, str], agent["metadata"]))
        return metadata, metadata.pop("daimon_spec_hash")

    await _reconcile_agent(client, boxed)
    created, created_hash = held()
    lifted = await _reconcile_agent(client, open_)
    opened, opened_hash = held()
    assert (await _reconcile_agent(client, open_)).action is Action.SKIPPED
    isolated_again = await _reconcile_agent(client, boxed)
    boxed_again, boxed_again_hash = held()
    assert (await _reconcile_agent(client, boxed)).action is Action.SKIPPED

    assert created == isolated_metadata
    assert lifted.action is Action.UPDATED
    assert opened == open_metadata
    assert isolated_again.action is Action.UPDATED
    assert boxed_again == isolated_metadata
    assert created_hash == opened_hash
    assert opened_hash == boxed_again_hash


@pytest.mark.parametrize(
    ("stamped_reads", "dry_run", "sent"),
    [
        pytest.param("all", False, [], id="selected"),
        pytest.param("all", True, [], id="selected, dry run"),
        pytest.param("fresh", False, [], id="only the fresh read has the stamp"),
        pytest.param("retry", False, ["/v1/agents/ag_reader"], id="stamped before the retry"),
    ],
)
@pytest.mark.parametrize(
    ("managed", "message"),
    [
        pytest.param(
            False,
            "alpha-reader is a report reader that Daimon keeps itself. "
            "It can't be updated from a file.",
            id="agents update",
        ),
        pytest.param(
            True,
            "Kept alpha-reader: it is a report reader that Daimon keeps itself.",
            id="defaults apply",
        ),
    ],
)
async def test_a_file_never_updates_a_report_reader(
    managed: bool,
    message: str,
    stamped_reads: str,
    dry_run: bool,
    sent: list[str],
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """The reader keeps its prompt and the older duplicate stays, also when the stamp appears
    after the listing or only once a first update met a version conflict."""
    unstamped = _tagged_agent(id_="ag_reader", name="alpha-reader", tenant_id=TENANT_ID)
    stamp = {"daimon_reader_of": "src-hash-1", "daimon_isolated": "true"}
    reader = {**unstamped, "metadata": {**unstamped["metadata"], **stamp}}
    older = {**unstamped, "id": "ag_older", "created_at": "2026-04-20T00:00:00Z"}
    listed = [reader if stamped_reads == "all" else unstamped, older]
    fresh = [unstamped, reader] if stamped_reads == "retry" else [reader]
    writes: list[str] = []

    def on_write(req: httpx.Request, _m: object) -> httpx.Response:
        writes.append(req.url.path)
        error = {"type": "invalid_request_error", "message": "Concurrent modification detected."}
        return httpx.Response(409, json={"type": "error", "error": error})

    router = MARouter()
    router.add("GET", r"/v1/agents", lambda _r, _m: list_response(listed))
    router.add(
        "GET", r"/v1/agents/ag_reader", lambda _r, _m: httpx.Response(200, json=fresh.pop(0))
    )
    router.add("POST", r"/v1/agents.*", on_write)
    client = build_fake_anthropic_http(router.dispatch).with_options(max_retries=0)
    spec = AgentSpec(name="alpha-reader", model="claude-sonnet-4-6", system="Mine.")

    with pytest.raises(DaimonError) as refused:
        await _reconcile_agent(
            client, spec, managed=managed, dry_run=dry_run, held_reads=db_session_factory
        )

    assert str(refused.value) == message
    assert writes == sent


async def test_an_operators_update_leaves_a_seeded_agent_marked_as_daimons_own() -> None:
    """`daimon agents update` leaves the mark out, and an update keeps a key it leaves out.
    So `daimon`, which only a marked `default` answers, still reaches the agent."""
    state = FakeMAState()
    state.agents["ag_seeded"] = _tagged_agent(
        id_="ag_seeded", name="default", tenant_id=TENANT_ID, managed=True
    )
    client = build_fake_anthropic_http(make_fake_ma_handler(state))
    spec = AgentSpec(name="default", model="claude-sonnet-4-6", system="Mine.")

    await _reconcile_agent(client, spec, managed=False)

    updated = state.agents["ag_seeded"]
    metadata = cast(dict[str, str], updated["metadata"])
    assert "Mine." in cast(str, updated["system"]), "the operator's file was written"
    assert metadata["daimon_managed"] == "true"
    found = await find_agent_by_daimon_tag(client, tenant_id=TENANT_ID, name="daimon")
    assert found is not None and found.id == "ag_seeded"


async def test_reconcile_agent_non_isolated_spec_still_gets_full_mcp_wiring() -> None:
    """Regression pin: gating on spec.isolated must not become over-broad —
    a non-isolated spec with the same public_url still gets both the
    daimon-mcp server and the mcp_toolset tool."""
    spec = _agent_spec()
    router = _router_with_agents([])
    created_payload: dict[str, Any] = {}

    def on_create(req: httpx.Request, _m: object) -> httpx.Response:
        created_payload.update(json.loads(req.content))
        return httpx.Response(
            200,
            json=_tagged_agent(id_="ag_full", name=spec.name, tenant_id=TENANT_ID),
        )

    router.add("POST", r"/v1/agents", on_create)
    client = build_fake_anthropic_http(router.dispatch)

    await _reconcile_agent(client, spec, public_url=_DEFAULT_MCP_URL)

    mcp_servers = created_payload.get("mcp_servers")
    assert mcp_servers and mcp_servers[0]["name"] == "daimon-mcp", (
        "non-isolated spec must still gain the default daimon-mcp server"
    )
    tool_types = [t.get("type") for t in created_payload.get("tools", [])]
    assert "mcp_toolset" in tool_types, "non-isolated spec must still gain the mcp_toolset tool"


async def test_platform_limited_skills_stay_off_the_seeded_agent_and_its_spec_hash() -> None:
    """The shipped default agent seeds exactly as it would without its platform-limited skills.

    `platforms` skills are added per session on their platforms, so the agent at
    the provider, its skills and `daimon_spec_hash` match a spec that never
    listed them: Slack and Discord see the same agent, and an existing
    deployment's `defaults apply` stays SKIPPED.
    """
    from pathlib import Path

    from daimon.core.defaults.loader import load_agent_specs

    root = Path(__file__).resolve().parents[4] / "defaults" / "agents"
    shipped = next(spec for spec in load_agent_specs(root) if spec.name == "default")
    limited = [ref for ref in shipped.skills if ref.platforms is not None]
    assert [(ref.type, ref.skill_id, ref.platforms) for ref in limited] == [
        *(("anthropic", name, ("teams",)) for name in ("docx", "pptx", "xlsx")),
        ("custom", "microsoft-365", ("teams",)),
        ("custom", "workflow-authoring", ("discord", "slack", "teams", "web")),
    ], "the default agent's platform-limited skills"
    without = shipped.model_copy(
        update={"skills": [ref for ref in shipped.skills if ref.platforms is None]}
    )
    listing = [
        skill_listed(
            id=f"sk_{ref.skill_id}",
            type="skill",
            display_title=tenant_scoped_display_title(tenant_id=TENANT_ID, name=ref.skill_id),
        ).model_dump(mode="json")
        for ref in without.skills
    ]

    async def created(spec: AgentSpec) -> dict[str, Any]:
        payload: dict[str, Any] = {}
        router = MARouter()
        router.add("GET", r"/v1/skills", lambda req, _m: list_response(listing))
        router.add("GET", r"/v1/agents", lambda req, _m: list_response([]))

        def on_create(req: httpx.Request, _m: object) -> httpx.Response:
            payload.update(json.loads(req.content))
            return httpx.Response(
                200, json=_tagged_agent(id_="ag", name="default", tenant_id=TENANT_ID)
            )

        router.add("POST", r"/v1/agents", on_create)
        outcome = await _reconcile_agent(build_fake_anthropic_http(router.dispatch), spec)
        assert outcome.action is Action.CREATED
        return payload

    seeded, reference = await created(shipped), await created(without)
    assert seeded["skills"] == reference["skills"], "no Teams-only skill goes on the agent"
    assert all(skill["type"] == "custom" for skill in seeded["skills"]), "no built-in either"
    assert seeded["metadata"]["daimon_spec_hash"] == reference["metadata"]["daimon_spec_hash"], (
        "the spec hash ignores platform-limited skills, so an applied deployment stays SKIPPED"
    )


async def test_a_users_agent_may_not_limit_a_skill_to_platforms() -> None:
    """Only seeded agents get platform skills at admission, so a user's spec is refused."""
    from daimon.core.errors import DefaultsError

    spec = _agent_spec(skills=[SkillRef(type="anthropic", skill_id="docx", platforms=("teams",))])
    router = MARouter()
    router.add("GET", r"/v1/agents", lambda req, _m: list_response([]))
    with pytest.raises(DefaultsError, match="limited to platforms"):
        await _reconcile_agent(build_fake_anthropic_http(router.dispatch), spec, managed=False)


_OTHER_TENANT_ID = uuid.UUID("00000000-0000-0000-0000-000000000002")


@pytest.mark.parametrize(
    "agents",
    [
        [_tagged_agent(id_="ag_renamed", name="default", tenant_id=TENANT_ID, managed=True)],
        [
            _tagged_agent(id_="ag_renamed", name="default", tenant_id=TENANT_ID, managed=True),
            _tagged_agent(id_="ag_users", name="daimon", tenant_id=TENANT_ID),
        ],
    ],
    ids=["renamed-only", "beside-a-users-daimon"],
)
async def test_reconcile_agent_leaves_seeded_agent_renamed_to_default_alone(
    agents: list[dict[str, Any]],
) -> None:
    """A later release renames the seeded `daimon` to `default` in place. The
    `daimon` spec must then write nothing: a create would fork the agent, an
    update would rename it back, and adopting a workspace's own `daimon` would
    overwrite it. No POST route is registered, so any write fails the test.
    """
    client = build_fake_anthropic_http(_router_with_agents(agents).dispatch)

    outcome = await _reconcile_agent(client, _agent_spec())

    assert outcome.action is Action.SKIPPED, "the renamed seeded agent is reported unchanged"
    assert outcome.anthropic_id == "ag_renamed", "the outcome names the renamed agent"


@pytest.mark.parametrize(
    "agents",
    [
        [_tagged_agent(id_="ag_users", name="default", tenant_id=TENANT_ID)],
        [_tagged_agent(id_="ag_other", name="default", tenant_id=_OTHER_TENANT_ID, managed=True)],
    ],
    ids=["unmanaged-default", "other-tenants-default"],
)
async def test_reconcile_agent_still_creates_daimon_beside_a_default_that_is_not_the_seeded_one(
    agents: list[dict[str, Any]],
) -> None:
    """Only this tenant's managed `default` stands in for the seeded agent; a
    workspace's own `default` or another tenant's never does.
    """
    router = _router_with_agents(agents)
    router.add(
        "POST",
        r"/v1/agents",
        lambda req, _m: httpx.Response(
            200, json=_tagged_agent(id_="ag_new", name="daimon", tenant_id=TENANT_ID)
        ),
    )
    client = build_fake_anthropic_http(router.dispatch)

    outcome = await _reconcile_agent(client, _agent_spec())

    assert outcome.action is Action.CREATED, "the seeded agent is created as before"
    assert outcome.anthropic_id == "ag_new", "the new agent is the created one"


async def test_reconcile_agent_updates_seeded_daimon_when_a_renamed_default_also_exists() -> None:
    """With the seeded `daimon` still live, reconcile updates it as before."""
    spec = _agent_spec()
    router = _router_with_agents(
        [
            _tagged_agent(id_="ag_seeded", name="daimon", tenant_id=TENANT_ID, managed=True),
            _tagged_agent(id_="ag_renamed", name="default", tenant_id=TENANT_ID, managed=True),
        ]
    )
    router.add(
        "POST",
        r"/v1/agents/ag_seeded",
        lambda req, _m: httpx.Response(
            200, json=_tagged_agent(id_="ag_seeded", name="daimon", tenant_id=TENANT_ID, version=2)
        ),
    )
    client = build_fake_anthropic_http(router.dispatch)

    outcome = await _reconcile_agent(client, spec)

    assert outcome.action is Action.UPDATED, "the live seeded agent is still updated"
    assert outcome.anthropic_id == "ag_seeded", "the update targets the seeded daimon"


async def test_reconcile_agent_when_creating_daimon_beside_the_renamed_seed_then_refuses() -> None:
    """The renamed seeded agent still answers `daimon`, so a new one may not take it."""
    agents = [_tagged_agent(id_="ag_renamed", name="default", tenant_id=TENANT_ID, managed=True)]
    client = build_fake_anthropic_http(_router_with_agents(agents).dispatch)

    with pytest.raises(AgentNameTaken):
        await reconcile_agent(
            client,
            _agent_spec(),
            tenant_id=TENANT_ID,
            dry_run=False,
            managed=False,
            create_only=True,
            settings=None,
        )


async def test_reconcile_agent_when_creating_default_beside_the_seeded_daimon_then_refuses() -> (
    None
):
    """The seeded `daimon` answers `default` until apply renames it into that name."""
    agents = [_tagged_agent(id_="ag_seeded", name="daimon", tenant_id=TENANT_ID, managed=True)]
    client = build_fake_anthropic_http(_router_with_agents(agents).dispatch)

    with pytest.raises(AgentNameTaken):
        await reconcile_agent(
            client,
            _agent_spec().model_copy(update={"name": "default"}),
            tenant_id=TENANT_ID,
            dry_run=False,
            managed=False,
            create_only=True,
            settings=None,
        )
