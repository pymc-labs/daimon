from __future__ import annotations

import re
import uuid
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import httpx
import pytest
import structlog.testing
from daimon.core.defaults.metadata import (
    MA_METADATA_KEY_MANAGED,
    MA_METADATA_KEY_NAME,
    MA_METADATA_KEY_TENANT,
)
from daimon.core.defaults.owned import owned_scope
from daimon.core.defaults.provisioning import reconcile_tenant_defaults, verify_tenant_defaults
from daimon.core.defaults.report import Action
from daimon.core.defaults.sweep import (
    sweep_removed_agents,
    sweep_removed_environments,
)
from daimon.core.stores.selfhosted_resources import SelfHostedAgents
from daimon.testing.factories import make_tenant
from daimon.testing.ma_models import ma_agent, ma_environment
from daimon.testing.room_spaces import record_steps, save_space_agents, save_unreadable_policy
from mux.contracts.ids import ModelRef
from mux.contracts.resources import AgentSpec
from mux.testing.drivers.anthropic.ma import (
    FakeMAState,
    MARouter,
    list_response,
    make_archive_agent_handler,
    make_fake_ma_handler,
)
from mux.testing.drivers.anthropic.ma import build_fake_anthropic as build_fake_anthropic_http
from sqlalchemy import Connection, event, text
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker

TENANT_ID = uuid.UUID("00000000-0000-0000-0000-000000000001")
_T8 = str(TENANT_ID)[:8]


def _tagged_agent(
    *, id_: str, name: str, managed: bool = True, skill_ids: list[str] | None = None
) -> dict[str, Any]:
    metadata: dict[str, str] = {
        MA_METADATA_KEY_TENANT: str(TENANT_ID),
        MA_METADATA_KEY_NAME: name,
    }
    if managed:
        metadata[MA_METADATA_KEY_MANAGED] = "true"
    skills = [{"type": "custom", "skill_id": sid, "version": "latest"} for sid in (skill_ids or [])]
    return ma_agent(
        id=id_, name=name, model="claude-opus-4-7", metadata=metadata, skills=skills
    ).model_dump(mode="json")


def _tagged_env(*, id_: str, name: str, managed: bool = True) -> dict[str, Any]:
    metadata: dict[str, str] = {
        MA_METADATA_KEY_TENANT: str(TENANT_ID),
        MA_METADATA_KEY_NAME: name,
    }
    if managed:
        metadata[MA_METADATA_KEY_MANAGED] = "true"
    return ma_environment(id=id_, name=name, metadata=metadata).model_dump(mode="json")


async def test_sweep_archives_removed_agents(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    archived: list[str] = []

    router = MARouter()
    router.add(
        "GET",
        r"/v1/agents",
        lambda req, _m: list_response(
            [_tagged_agent(id_="ag_1", name="gone"), _tagged_agent(id_="ag_2", name="kept")]
        ),
    )
    router.add(
        "POST",
        r"/v1/agents/ag_1/archive",
        lambda req, _m: (
            archived.append("ag_1")
            or httpx.Response(
                200,
                json=ma_agent(id="ag_1", name="gone", model="claude-opus-4-7").model_dump(
                    mode="json"
                ),
            )
        ),
    )
    client = build_fake_anthropic_http(router.dispatch)

    outcomes = await sweep_removed_agents(
        client,
        present_names={"kept"},
        tenant_id=TENANT_ID,
        dry_run=False,
        records=db_session_factory,
    )
    assert [o.name for o in outcomes] == ["gone"]
    assert outcomes[0].action is Action.ARCHIVED
    assert archived == ["ag_1"], "agents.archive must have been called with ag_1"


_KEPT_FOR_ONE_SPACE = (
    "Kept gone: the Space 'Acme' uses it. Change the Space's agent, then restart Daimon."
)
_KEPT_FOR_TWO_SPACES = (
    "Kept gone: the Spaces 'Acme' and 'Beta' use it. Change the agent of these Spaces, then "
    "restart Daimon."
)
_KEPT_GONE_UNREAD = (
    "Kept gone: the access settings could not be read, so a Space may use it. Fix them, then "
    "restart Daimon."
)
_KEPT_SPARE_UNREAD = (
    "Kept spare: the access settings could not be read, so a Space may use it. Fix them, then "
    "restart Daimon."
)


@pytest.mark.parametrize("dry_run", [False, True], ids=["apply", "dry run"])
@pytest.mark.parametrize(
    ("spaces", "outcomes", "archived"),
    [
        (
            {"Acme": "gone"},
            [("gone", "deferred", _KEPT_FOR_ONE_SPACE), ("spare", "archived", None)],
            ["ag_spare"],
        ),
        (
            {"Acme": "gone", "Beta": "gone"},
            [("gone", "deferred", _KEPT_FOR_TWO_SPACES), ("spare", "archived", None)],
            ["ag_spare"],
        ),
        (
            None,
            [("gone", "deferred", _KEPT_GONE_UNREAD), ("spare", "deferred", _KEPT_SPARE_UNREAD)],
            [],
        ),
    ],
    ids=["one Space", "two Spaces", "unreadable settings"],
)
async def test_defaults_keep_and_report_a_removed_agent_a_space_uses(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
    spaces: dict[str, str | None] | None,
    outcomes: list[tuple[str, str, str | None]],
    archived: list[str],
    dry_run: bool,
) -> None:
    """An archive can't be undone and leaves the Space's people with no answer, so the agent
    stays. The rest of the sweep goes on, and nothing counts as failed."""
    tenant = await make_tenant(db_session)
    if spaces is None:
        await save_unreadable_policy(db_session, tenant_id=tenant.id)
    else:
        await save_space_agents(db_session, tenant_id=tenant.id, agents=spaces)
    await db_session.commit()
    agents = [
        ma_agent(
            id=f"ag_{name}",
            name=name,
            tenant_id=tenant.id,
            metadata={MA_METADATA_KEY_MANAGED: "true"},
        ).model_dump(mode="json")
        for name in ("gone", "spare")
    ]
    written: list[str] = []

    def write(request: httpx.Request, _m: object) -> httpx.Response:
        written.append(request.url.path)
        return make_archive_agent_handler()(request)

    router = MARouter()
    router.add("GET", r"/v1/agents", lambda _req, _m: list_response(agents))
    router.add("GET", r"/v1/(environments|skills)", lambda _req, _m: list_response([]))
    router.add("POST", r"/v1/agents/([^/]+)/archive", write)
    run = verify_tenant_defaults if dry_run else reconcile_tenant_defaults

    with structlog.testing.capture_logs() as logs:
        report = await run(
            build_fake_anthropic_http(router.dispatch),
            db_session_factory,
            tmp_path,
            tenant_id=tenant.id,
            settings=None,
        )

    assert [(o.name, o.action.value, o.error) for o in report.agents] == outcomes
    assert not report.is_failure()
    assert written == ([] if dry_run else [f"/v1/agents/{id_}/archive" for id_ in archived])
    assert [
        (log["log_level"], log["tenant_id"], log["name"], log["reason"])
        for log in logs
        if log["event"] == "defaults.sweep_agent_kept"
    ] == [
        ("warning", str(tenant.id), name, reason)
        for name, action, reason in outcomes
        if action == "deferred"
    ]


def _managed(id_: str, name: str, *, year: int = 2026) -> dict[str, Any]:
    return ma_agent(
        id=id_,
        name=name,
        tenant_id=TENANT_ID,
        metadata={MA_METADATA_KEY_MANAGED: "true"},
        created_at=datetime(year, 1, 1, tzinfo=UTC),
    ).model_dump(mode="json")


@pytest.mark.parametrize("order", [("ag_old", "ag_new"), ("ag_new", "ag_old")], ids="-".join)
async def test_a_sweep_keeps_only_the_namesake_that_answers_the_space(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    order: tuple[str, str],
) -> None:
    """The newest `gone` answers. The older one goes as before, whichever is listed first, and
    each is asked about right before its own archive."""
    await make_tenant(db_session, id=TENANT_ID)
    await save_space_agents(db_session, tenant_id=TENANT_ID, agents={"Acme": "gone"})
    await db_session.commit()
    agents = {
        "ag_old": _managed("ag_old", "gone", year=2025),
        "ag_new": _managed("ag_new", "gone", year=2026),
    }
    steps: list[str] = []

    def listed(_request: httpx.Request, _m: object) -> httpx.Response:
        steps.append("list")
        return list_response([agents[id_] for id_ in order if id_ in agents])

    def archive(request: httpx.Request, m: re.Match[str]) -> httpx.Response:
        steps.append(f"archive {m.group(1)}")
        del agents[m.group(1)]
        return make_archive_agent_handler()(request)

    router = MARouter()
    router.add("GET", r"/v1/agents", listed)
    router.add("POST", r"/v1/agents/([^/]+)/archive", archive)
    with record_steps(db_session_factory, steps):
        outcomes = await sweep_removed_agents(
            build_fake_anthropic_http(router.dispatch),
            present_names=set(),
            tenant_id=TENANT_ID,
            dry_run=False,
            records=db_session_factory,
        )

    assert {o.anthropic_id: o.action.value for o in outcomes} == {
        "ag_old": "archived",
        "ag_new": "deferred",
    }
    asked = ["policy read", "record read", "list"]
    assert steps == ["list"] + (
        [*asked, "archive ag_old", *asked]
        if order[0] == "ag_old"
        else [*asked, *asked, "archive ag_old"]
    )


async def test_a_sweep_with_no_space_naming_an_agent_asks_the_provider_nothing_more(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    await make_tenant(db_session, id=TENANT_ID)
    await save_space_agents(db_session, tenant_id=TENANT_ID, agents={"Acme": None})
    await db_session.commit()
    calls: list[tuple[str, str]] = []
    agents = [_managed("ag_gone", "gone"), _managed("ag_spare", "spare")]

    def respond(request: httpx.Request) -> httpx.Response:
        calls.append((request.method, request.url.path))
        if request.method == "GET":
            return list_response(agents)
        return make_archive_agent_handler()(request)

    await sweep_removed_agents(
        build_fake_anthropic_http(respond),
        present_names=set(),
        tenant_id=TENANT_ID,
        dry_run=False,
        records=db_session_factory,
    )

    assert calls == [
        ("GET", "/v1/agents"),
        ("POST", "/v1/agents/ag_gone/archive"),
        ("POST", "/v1/agents/ag_spare/archive"),
    ]


@pytest.mark.parametrize(
    ("space_agent", "record", "kept"),
    [("other", "other", True), ("default", "daimon", True), ("else", "other", False)],
    ids=["a Space names it", "a Space names the built-in's other name", "no Space names it"],
)
async def test_a_sweep_keeps_an_agent_while_the_record_a_space_names_does_not_parse(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    space_agent: str,
    record: str,
    kept: bool,
) -> None:
    """Which agent the Space reaches can't be told then. The built-in's alternative name is read
    too. A record outside those lookups is not."""
    await make_tenant(db_session, id=TENANT_ID)
    await save_space_agents(db_session, tenant_id=TENANT_ID, agents={"Acme": space_agent})
    await db_session.commit()
    await SelfHostedAgents(db_session_factory).create(
        owned_scope(TENANT_ID, None),
        AgentSpec(name=record, model=ModelRef(provider="selfhosted", id="z-ai/glm-5.2")),
        key=record,
    )
    async with db_session_factory.begin() as session:
        await session.execute(text("UPDATE selfhosted_agents SET spec = '{}'::jsonb"))
    router = MARouter()
    router.add("GET", r"/v1/agents", lambda _req, _m: list_response([_managed("ag_gone", "gone")]))
    router.add(
        "POST", r"/v1/agents/ag_gone/archive", lambda req, _m: make_archive_agent_handler()(req)
    )

    [outcome] = await sweep_removed_agents(
        build_fake_anthropic_http(router.dispatch),
        present_names=set(),
        tenant_id=TENANT_ID,
        dry_run=False,
        records=db_session_factory,
    )

    assert (outcome.action, outcome.error) == (
        (
            Action.DEFERRED,
            "Kept gone: an agent stored here could not be read, so a Space may use this one. "
            "Fix it, then restart Daimon.",
        )
        if kept
        else (Action.ARCHIVED, None)
    )


async def test_what_an_archive_depends_on_is_read_on_the_connection_that_holds_the_lock(
    db_session: AsyncSession, db_committing_engine: AsyncEngine, tmp_path: Path
) -> None:
    """One duplicate and one removed agent: neither check takes a second connection."""
    tenant = await make_tenant(db_session)
    await save_space_agents(db_session, tenant_id=tenant.id, agents={"Acme": "helper"})
    await db_session.commit()
    (tmp_path / "agents").mkdir()
    (tmp_path / "agents" / "helper.yaml").write_text("name: helper\nmodel: claude-sonnet-4-6\n")
    state, archived = FakeMAState(), list[str]()
    for id_, name, year in (
        ("ag_new", "helper", 2026),
        ("ag_old", "helper", 2025),
        ("ag_gone", "gone", 2025),
    ):
        agent = _managed(id_, name, year=year)
        agent["metadata"][MA_METADATA_KEY_TENANT] = str(tenant.id)
        state.agents[id_] = agent
    crud = make_fake_ma_handler(state)

    def respond(request: httpx.Request) -> httpx.Response:
        if request.url.path.endswith("/archive"):
            id_ = request.url.path.split("/")[3]
            del state.agents[id_]
            archived.append(id_)
            return make_archive_agent_handler()(request)
        if request.url.path in ("/v1/environments", "/v1/skills"):
            return list_response([])
        return crud(request)

    locked: set[int] = set()
    reads: list[tuple[str, int]] = []

    def on_statement(conn: Connection, _cursor: object, statement: str, *_: object) -> None:
        connection = id(conn.connection.dbapi_connection)
        if "pg_advisory_xact_lock(" in statement:
            locked.add(connection)
        if "FROM tenant_access_policies" in statement:
            reads.append(("policy", connection))
        if "FROM selfhosted_agents" in statement:
            reads.append(("record", connection))

    event.listen(db_committing_engine.sync_engine, "before_cursor_execute", on_statement)
    try:
        report = await reconcile_tenant_defaults(
            build_fake_anthropic_http(respond),
            async_sessionmaker(db_committing_engine, expire_on_commit=False),
            tmp_path,
            tenant_id=tenant.id,
            settings=None,
        )
    finally:
        event.remove(db_committing_engine.sync_engine, "before_cursor_execute", on_statement)

    assert not report.is_failure()
    assert archived[-2:] == ["ag_old", "ag_gone"]
    [lock_connection] = locked
    assert [kind for kind, _ in reads] == [
        *["policy", "record"],  # the duplicate, before the update
        *["policy", "record"],  # and right before its archive
        *["policy", "record"],  # the removed agent
    ]
    assert all(connection == lock_connection for _, connection in reads)


async def test_sweep_preserves_user_fork_agents(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """A user fork (created via `daimon agents fork`) carries no
    daimon_managed=true marker. The sweep must ignore it — otherwise every
    user fork is nuked on the next scheduler boot (smoke matrix #21 FAIL,
    reproduced 2026-05-21).
    """
    archived: list[str] = []

    router = MARouter()
    router.add(
        "GET",
        r"/v1/agents",
        lambda req, _m: list_response(
            [
                _tagged_agent(id_="ag_kept", name="daimon"),
                _tagged_agent(id_="ag_fork", name="my-fork", managed=False),
            ]
        ),
    )
    router.add(
        "POST",
        r"/v1/agents/ag_fork/archive",
        lambda req, _m: (
            archived.append("ag_fork")
            or httpx.Response(500, json={"error": "should not have been called"})
        ),
    )
    client = build_fake_anthropic_http(router.dispatch)

    outcomes = await sweep_removed_agents(
        client,
        present_names={"daimon"},
        tenant_id=TENANT_ID,
        dry_run=False,
        records=db_session_factory,
    )
    assert outcomes == [], "sweep must skip user forks (no daimon_managed marker)"
    assert archived == [], "agents.archive must NOT have been called for the user fork"


async def test_sweep_spares_seeded_agent_renamed_to_default(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """A later release renames the seeded `daimon` to `default` in place. Code
    shipping only `daimon.yaml` must not archive that agent, in any case of the
    name, while a managed agent of any other removed name is still archived.
    """
    archived: list[str] = []

    router = MARouter()
    router.add(
        "GET",
        r"/v1/agents",
        lambda req, _m: list_response(
            [
                _tagged_agent(id_="ag_renamed", name="default"),
                _tagged_agent(id_="ag_upper", name="Default"),
                _tagged_agent(id_="ag_gone", name="gone"),
            ]
        ),
    )
    router.add(
        "POST",
        r"/v1/agents/ag_gone/archive",
        lambda req, _m: (
            archived.append("ag_gone")
            or httpx.Response(200, json=ma_agent(id="ag_gone", name="gone").model_dump(mode="json"))
        ),
    )
    client = build_fake_anthropic_http(router.dispatch)

    outcomes = await sweep_removed_agents(
        client,
        present_names={"daimon"},
        tenant_id=TENANT_ID,
        dry_run=False,
        records=db_session_factory,
    )
    assert [o.name for o in outcomes] == ["gone"], "only the unrelated agent is swept"
    assert archived == ["ag_gone"], "the renamed seeded agent must never be archived"


async def test_sweep_preserves_user_fork_environments() -> None:
    """Parity with agents: a user-forked env without daimon_managed must
    survive the sweep — no archive (or delete) request reaches the fork.
    """
    mutated: list[str] = []

    router = MARouter()
    router.add(
        "GET",
        r"/v1/environments",
        lambda req, _m: list_response(
            [
                _tagged_env(id_="env_kept", name="default"),
                _tagged_env(id_="env_fork", name="my-env", managed=False),
            ]
        ),
    )
    router.add(
        "POST",
        r"/v1/environments/env_fork/archive",
        lambda req, _m: (
            mutated.append("env_fork")
            or httpx.Response(500, json={"error": "should not have been called"})
        ),
    )
    client = build_fake_anthropic_http(router.dispatch)

    outcomes = await sweep_removed_environments(
        client, present_names={"default"}, tenant_id=TENANT_ID, dry_run=False
    )
    assert outcomes == [], "sweep must skip user-forked envs"
    assert mutated == [], "environments.archive must NOT have been called for the fork"


async def test_sweep_archives_removed_environments() -> None:
    """A managed env absent from present_names is ARCHIVED, not hard-deleted (ENVC-01).
    Removing the YAML for an env must never physically destroy it on MA."""
    archived: list[str] = []

    router = MARouter()
    router.add(
        "GET",
        r"/v1/environments",
        lambda req, _m: list_response(
            [_tagged_env(id_="env_1", name="gone"), _tagged_env(id_="env_2", name="kept")]
        ),
    )
    router.add(
        "POST",
        r"/v1/environments/env_1/archive",
        lambda req, _m: (
            archived.append("env_1")
            or httpx.Response(
                200,
                json=ma_environment(id="env_1", name="gone").model_dump(mode="json"),
            )
        ),
    )
    # Fail loudly if a hard-delete is ever attempted.
    router.add(
        "DELETE",
        r"/v1/environments/env_1",
        lambda req, _m: httpx.Response(500, json={"error": "delete must not be called"}),
    )
    client = build_fake_anthropic_http(router.dispatch)

    outcomes = await sweep_removed_environments(
        client, present_names={"kept"}, tenant_id=TENANT_ID, dry_run=False
    )
    assert [o.name for o in outcomes] == ["gone"]
    assert outcomes[0].action is Action.ARCHIVED, (
        "removed env outcome must be ARCHIVED, not DELETED"
    )
    assert archived == ["env_1"], "environments.archive must have been called with env_1"


async def test_sweep_dry_run_environments() -> None:
    """dry_run sweep reports Action.ARCHIVED and issues no archive/delete request."""
    router = MARouter()
    router.add(
        "GET",
        r"/v1/environments",
        lambda req, _m: list_response([_tagged_env(id_="env_1", name="gone")]),
    )
    # No archive/delete handler — MARouter raises if either is called.
    client = build_fake_anthropic_http(router.dispatch)

    outcomes = await sweep_removed_environments(
        client, present_names=set(), tenant_id=TENANT_ID, dry_run=True
    )
    assert [o.name for o in outcomes] == ["gone"]
    assert outcomes[0].action is Action.ARCHIVED, "dry_run env outcome must be ARCHIVED"


async def test_sweep_dry_run_agents(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    router = MARouter()
    router.add(
        "GET",
        r"/v1/agents",
        lambda req, _m: list_response([_tagged_agent(id_="ag_1", name="gone")]),
    )
    # No archive handler — router raises if archive is called
    client = build_fake_anthropic_http(router.dispatch)

    outcomes = await sweep_removed_agents(
        client,
        present_names=set(),
        tenant_id=TENANT_ID,
        dry_run=True,
        records=db_session_factory,
    )
    assert [o.name for o in outcomes] == ["gone"]
    assert outcomes[0].action is Action.ARCHIVED


async def test_sweep_noop_when_all_present(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    router = MARouter()
    router.add(
        "GET",
        r"/v1/agents",
        lambda req, _m: list_response([_tagged_agent(id_="ag_1", name="daimon")]),
    )
    router.add(
        "GET",
        r"/v1/environments",
        lambda req, _m: list_response([_tagged_env(id_="env_1", name="default")]),
    )
    client = build_fake_anthropic_http(router.dispatch)

    agent_outcomes = await sweep_removed_agents(
        client,
        present_names={"daimon"},
        tenant_id=TENANT_ID,
        dry_run=False,
        records=db_session_factory,
    )
    env_outcomes = await sweep_removed_environments(
        client, present_names={"default"}, tenant_id=TENANT_ID, dry_run=False
    )
    assert agent_outcomes == []
    assert env_outcomes == []
