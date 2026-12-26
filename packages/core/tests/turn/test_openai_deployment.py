"""Offline application runtime construction from explicit authorized deployment."""

from __future__ import annotations

import asyncio
import json
import os
import uuid
from collections.abc import AsyncIterator
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace
from typing import Any, cast

import httpx
import pytest
from daimon.core.config import AnthropicSettings, DatabaseSettings, Settings, TurnSettings
from daimon.core.ma_resolver import new_resolver_cache
from daimon.core.scope import DeploymentDefault
from daimon.core.stores.agent_notices import take_agent_notices
from daimon.core.stores.mux_state import PostgresStateStore
from daimon.core.turn import openai_host
from daimon.core.turn.admission import Admission
from daimon.core.turn.deps import TurnDeps, build_turn_deps
from daimon.core.turn.errors import AdmissionDenied
from daimon.core.turn.openai_deployment import build_openai_runtime
from daimon.core.turn.openai_host import OpenAIHostRuntime
from daimon.core.turn.openai_state import OpenAIRecoveryJournal, OpenAIUsageRevisions
from daimon.core.turn.outcomes import drain_outcomes
from daimon.core.turn.prepare import (
    DEFAULT_MA_CAPABILITIES,
    ProviderPreparationRequest,
    bind_session_impl,
)
from daimon.core.turn.run import run_prepared_turn
from daimon.core.turn.runtimes import build_channel_runtime
from daimon.testing.factories import make_tenant
from daimon.testing.turn_fakes import RecordingLifecycle
from mux.contracts.config import BackendConfig, ConfigRevision, resolve_default
from mux.contracts.ids import ThreadRef
from mux.drivers.openai import deployment
from mux.errors import ScopeViolation
from mux.profiles import PERSISTENT_WORKSPACE
from mux.state.lease import Slot
from mux.testing.drivers.anthropic.ma_transport import ScriptedTransport
from openai import AsyncOpenAI
from pydantic import JsonValue, PostgresDsn, SecretStr
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from .test_openai_host import Wire
from .test_openai_host import composed as composed
from .test_provider_dispatch import ACCOUNT, PROFILE, REVISION, SCOPE, TENANT, admission


@pytest.fixture
async def application(
    monkeypatch: pytest.MonkeyPatch,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> AsyncIterator[ProviderPreparationRequest]:
    monkeypatch.setitem(Settings.model_config, "env_file", None)
    monkeypatch.setitem(Settings.model_config, "env_prefix", "N4_OFFLINE_UNUSED_")
    settings = Settings(
        anthropic=AnthropicSettings(api_key=SecretStr("offline")),
        database=DatabaseSettings(url=PostgresDsn("postgresql+asyncpg://offline/unused")),
        turn=TurnSettings(channel_backends=True),
    )
    native = ScriptedTransport()
    async with native.client() as client:
        deps = build_turn_deps(
            settings,
            client,
            db_session_factory,
            deployment_default=DeploymentDefault(),
            resolver_cache=new_resolver_cache(),
            billing_config=None,
        )
        assert deps.turn_runtime_factory is build_channel_runtime
        assert not deps.turn_runtimes and deps.state_store is None
        yield ProviderPreparationRequest(
            deps,
            admission(),
            SCOPE,
            TENANT,
            "slack",
            "caller",
            "thread",
            ACCOUNT,
            True,
            DEFAULT_MA_CAPABILITIES,
            None,
            datetime.now(UTC) + timedelta(seconds=30),
            lambda: datetime.now(UTC),
        )
    assert native.requests == []


def entry() -> dict[str, JsonValue]:
    return {
        "profile": PROFILE,
        "tenant_id": SCOPE.tenant_id,
        "platform": "slack",
        "channel_id": "channel",
        "account_id": SCOPE.account_id,
        "config_digest": REVISION.digest,
        "project": "project",
        "agent_id": "native-agent",
        "environment_id": "native-template",
        "api_key_env": "N4_OFFLINE_OPENAI_KEY",
        "spend_limit_usd_cents": 4,
    }


def manifest(monkeypatch: pytest.MonkeyPatch, path: Path, rows: list[dict[str, JsonValue]]) -> None:
    path.write_text(json.dumps(rows))
    monkeypatch.setenv("DAIMON_TURN__PROVIDER_RUNTIME_FILE", str(path))


@pytest.mark.parametrize("selection", ["unset", "anthropic", "disabled", "gemini"])
async def test_unconfigured_application_never_discovers_provider_credentials(
    application: ProviderPreparationRequest,
    monkeypatch: pytest.MonkeyPatch,
    selection: str,
) -> None:
    original = os.environ.get

    def forbidden(name: str, default: str | None = None) -> str | None:
        if name in ("DAIMON_TURN__PROVIDER_RUNTIME_FILE", "N4_OFFLINE_OPENAI_KEY"):
            raise AssertionError("unconfigured runtime inspected environment: " + name)
        return original(name, default)

    monkeypatch.setattr(os.environ, "get", forbidden)
    selected = application.admission
    deps = application.deps
    if selection == "unset":
        selected = replace(selected, backend_revision=None)
    elif selection == "anthropic":
        selected = replace(
            selected,
            backend_revision=ConfigRevision.create(
                REVISION.channel, 1, resolve_default(BackendConfig())
            ),
        )
    elif selection == "disabled":
        deps = replace(deps, channel_backends=False)
    else:
        selected = replace(
            selected,
            backend_revision=ConfigRevision.create(
                REVISION.channel,
                1,
                resolve_default(
                    BackendConfig(
                        backend="gemini", profile="gemini.inline_reuse", model="gemini-3.8-flash"
                    )
                ),
            ),
        )
    with pytest.raises(AdmissionDenied):
        build_channel_runtime(replace(application, admission=selected, deps=deps))


@pytest.mark.parametrize(
    "invalid",
    [
        "absent",
        "missing",
        "malformed",
        "duplicate",
        "tenant",
        "platform",
        "account",
        "channel",
        "digest",
        "inline-secret",
        "controls",
        "large",
    ],
)
async def test_missing_or_foreign_deployment_refuses_without_credentials(
    application: ProviderPreparationRequest,
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    invalid: str,
) -> None:
    path = tmp_path / "runtime.json"
    row = entry()
    if invalid in ("tenant", "platform", "account", "channel", "digest"):
        row[
            {
                "tenant": "tenant_id",
                "platform": "platform",
                "account": "account_id",
                "channel": "channel_id",
                "digest": "config_digest",
            }[invalid]
        ] = "foreign"
    elif invalid == "inline-secret":
        row["api_key"] = "must-never-appear-in-errors"
    elif invalid == "controls":
        row["spend_limit_usd_cents"] = 0
    manifest(monkeypatch, path, [row, row] if invalid == "duplicate" else [row])
    if invalid == "absent":
        monkeypatch.delenv("DAIMON_TURN__PROVIDER_RUNTIME_FILE")
    elif invalid == "missing":
        path.unlink()
    elif invalid == "malformed":
        path.write_text("not json")
    elif invalid == "large":
        path.write_bytes(b" " * (1_048_576 + 1))
    original = os.environ.get

    def refuse_key(name: str, default: str | None = None) -> str | None:
        if name == "N4_OFFLINE_OPENAI_KEY":
            raise AssertionError("invalid deployment discovered a credential")
        return original(name, default)

    monkeypatch.setattr(os.environ, "get", refuse_key)
    with pytest.raises(AdmissionDenied) as error:
        build_channel_runtime(application)
    assert "must-never-appear-in-errors" not in str(error.value)
    assert "runtime.json" not in str(error.value)


async def test_plan_is_scoped_and_credential_access_is_deferred(
    application: ProviderPreparationRequest,
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    manifest(monkeypatch, tmp_path / "runtime.json", [entry()])
    monkeypatch.delenv("N4_OFFLINE_OPENAI_KEY", raising=False)
    runtime = build_channel_runtime(application)
    assert isinstance(runtime, OpenAIHostRuntime)
    assert isinstance(runtime.journal, OpenAIRecoveryJournal)
    assert isinstance(runtime.usage_store, OpenAIUsageRevisions)
    from daimon.core.pricing import provider_prices

    assert runtime.account_scope_id == "project"
    assert runtime.price is provider_prices(PROFILE)[("openai", REVISION.model)]
    # No meter reports the container fee: usage settles at $0 infrastructure, never pending.
    assert await runtime.infrastructure(cast(Any, None)) == 0
    # Our OpenAI project rejects `spend_control`: Luna never asks for a native cap.
    assert runtime.controls.spend_limit_usd_cents is None
    plan = await runtime.session_plan(application)
    assert plan.agent.id == "native-agent" and plan.agent.id != application.admission.agent.id
    assert plan.environment is not None and plan.environment.id == "native-template"
    assert plan.agent.tenant_id == SCOPE.tenant_id and plan.agent.account_id == SCOPE.account_id
    assert plan.config_revision == REVISION.local
    assert runtime.authorization(SCOPE, "agent", "native-agent")
    assert not runtime.authorization(SCOPE, "agent", "another-agent")
    foreign = SCOPE.model_copy(update={"account_id": "foreign"})
    assert not runtime.authorization(foreign, "session", "native-openai-session")
    # Input files the host uploads (a keys file, files carried from an earlier agent), not
    # the files a session published.
    assert runtime.authorization(SCOPE, "artifact", None)
    assert runtime.authorization(SCOPE, "artifact", "file:uploaded")
    assert not runtime.authorization(SCOPE, "artifact", "session:published")
    assert not runtime.authorization(foreign, "artifact", None)
    assert not runtime.authorization(foreign, "artifact", "file:uploaded")
    with pytest.raises(ScopeViolation):
        runtime.transport_factory(REVISION, foreign)
    with pytest.raises(ScopeViolation):
        await runtime.session_plan(replace(application, scope=foreign))
    with pytest.raises(AdmissionDenied):
        runtime.transport_factory(REVISION, SCOPE)


async def test_omitted_native_spend_control_is_preserved(
    application: ProviderPreparationRequest,
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    row = entry()
    del row["spend_limit_usd_cents"]
    manifest(monkeypatch, tmp_path / "runtime.json", [row])
    runtime = build_channel_runtime(application)
    assert isinstance(runtime, OpenAIHostRuntime)
    assert runtime.controls.spend_limit_usd_cents is None
    assert runtime.controls.multi_agent_enabled is False
    assert runtime.controls.container_size == "small"


async def test_a_luna_root_sends_no_native_spend_control(application, monkeypatch, tmp_path):
    """Our OpenAI project rejects `spend_control` on every create (HTTP 400, Ref Y7D94P).

    The profile says so, so a row's limit never compiles to the field and no echo is
    required; admission and the turn deadline bound the turn.
    """
    manifest(monkeypatch, tmp_path / "runtime.json", [entry()])
    monkeypatch.setenv("N4_OFFLINE_OPENAI_KEY", "offline-only")
    wire = Wire()
    wire.expected_spend_limit = None

    def handle(request):
        if request.method == "POST" and request.url.path.endswith("/agents/sessions"):
            assert "spend_control" not in json.loads(request.content)
            wire.requests.append(request)
            return httpx.Response(200, json=wire.session())
        return wire.handle(request)

    monkeypatch.setattr(deployment, "_http_transport", lambda: httpx.MockTransport(handle))
    runtime = build_openai_runtime(application)
    assert runtime.controls.spend_limit_usd_cents is None
    spec = await runtime.session_plan(application)
    backend = openai_host.driver(runtime, REVISION, SCOPE)
    await backend.sessions.create(SCOPE, spec, key="root-controlled-create")
    assert len([call for call in wire.requests if call.method == "POST"]) == 1
    assert not wire.turns


async def test_other_channel_keys_and_plans_are_never_reused(
    application: ProviderPreparationRequest,
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    other = entry()
    other["channel_id"] = "other-channel"
    other["agent_id"] = "other-native-agent"
    other["project"] = "other-project"
    other["api_key_env"] = "N4_OFFLINE_OTHER_KEY"
    manifest(monkeypatch, tmp_path / "runtime.json", [other, entry()])
    original = os.environ.get

    def refuse_other(name: str, default: str | None = None) -> str | None:
        if name == "N4_OFFLINE_OTHER_KEY":
            raise AssertionError("selected channel discovered another credential")
        return original(name, default)

    monkeypatch.setattr(os.environ, "get", refuse_other)
    runtime = build_channel_runtime(application)
    assert isinstance(runtime, OpenAIHostRuntime)
    plan = await runtime.session_plan(application)
    assert plan.agent.id == "native-agent" and runtime.account_scope_id == "project"
    next_revision = REVISION.model_copy(update={"local": 2, "digest": "changed-digest"})
    with pytest.raises(ScopeViolation):
        runtime.transport_factory(next_revision, SCOPE)
    with pytest.raises(AdmissionDenied):
        build_channel_runtime(
            replace(
                application,
                admission=replace(application.admission, backend_revision=next_revision),
            )
        )


async def test_denied_policy_never_reads_selected_key_or_constructs_transport(
    application: ProviderPreparationRequest,
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    manifest(monkeypatch, tmp_path / "runtime.json", [entry()])
    keys: list[str] = []
    original = os.environ.get

    def tracked(name: str, default: str | None = None) -> str | None:
        keys.append(name)
        return original(name, default)

    monkeypatch.setattr(os.environ, "get", tracked)

    async def deny(deps: TurnDeps, selected: Admission) -> Admission:
        # A read-only stamp no longer denies on a provider host; a lost policy does.
        raise AdmissionDenied(reason="invoker_not_allowed")

    monkeypatch.setattr(openai_host, "reauthorize", deny)
    with pytest.raises(AdmissionDenied):
        await bind_session_impl(
            application.deps,
            application.admission,
            tenant_id=TENANT,
            platform="slack",
            external_user_id="caller",
            thread_id="thread",
            session_account_id=ACCOUNT,
            reuse_existing=True,
        )
    assert "N4_OFFLINE_OPENAI_KEY" not in keys


async def test_real_application_prepares_and_runs_using_builtin_runtime(
    application: ProviderPreparationRequest,
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    db_clean: None,
) -> None:
    row = entry()
    del row["spend_limit_usd_cents"]
    manifest(monkeypatch, tmp_path / "runtime.json", [row])
    monkeypatch.setenv("N4_OFFLINE_OPENAI_KEY", "offline-only")
    wire = Wire()
    clients: list[AsyncOpenAI] = []

    def handle(request: httpx.Request) -> httpx.Response:
        assert request.headers["OpenAI-Project"] == "project"
        if request.method == "POST" and request.url.path.endswith("/agents/sessions"):
            wire.requests.append(request)
            body = json.loads(request.content)
            assert "spend_control" not in body
            assert body["agent"] == {"model": "gpt-6-luna", "multi_agent": {"enabled": False}}
            assert body["environment"]["container_size"] == "small"
            assert request.headers["Idempotency-Key"].startswith("openai:prepare:")
            return httpx.Response(200, json=wire.session())
        return wire.handle(request)

    original = deployment._ConfiguredTransport._client  # pyright: ignore[reportPrivateUsage]

    def sdk(self: deployment._ConfiguredTransport) -> AsyncOpenAI:  # pyright: ignore[reportPrivateUsage]
        client = original(self)
        clients.append(client)
        return client

    # Only the native network boundary is replaced. The actual product SDK,
    # guard, HTTP ownership, deployment loader and host preparation remain real.
    monkeypatch.setattr(deployment, "_http_transport", lambda: httpx.MockTransport(handle))
    monkeypatch.setattr(deployment._ConfiguredTransport, "_client", sdk)  # pyright: ignore[reportPrivateUsage]
    assert clients == []
    async with application.deps.sessionmaker() as db, db.begin():
        await make_tenant(db, id=TENANT)
    prepared = await bind_session_impl(
        application.deps,
        application.admission,
        tenant_id=TENANT,
        platform="slack",
        external_user_id="caller",
        thread_id="thread",
        session_account_id=ACCOUNT,
        reuse_existing=True,
    )
    assert isinstance(prepared.runtime, OpenAIHostRuntime)
    assert prepared.session_ref is not None and prepared.session_ref.provider == "openai"
    assert not application.deps.turn_runtimes and application.deps.state_store is None

    async def reseed() -> str:
        return "question"

    async def forbidden_anthropic_backfill(*args: object, **kwargs: object) -> None:
        pytest.fail("foreign native sessions must not enter Anthropic billing catch-up")

    monkeypatch.setattr("daimon.core.turn.run.settle_session", forbidden_anthropic_backfill)

    result = await run_prepared_turn(
        application.deps,
        prepared,
        tenant_id=TENANT,
        platform="slack",
        thread_id="thread",
        external_user_id="caller",
        user_message="question",
        lifecycle=RecordingLifecycle(),
        cancel=asyncio.Event(),
        reseed_user_message=reseed,
        recovery_lifecycle=lambda cancel: RecordingLifecycle(),
        render_interval_s=0.01,
        operation_key="deployment-host-turn",
    )
    await drain_outcomes()
    assert result.state.error is None and "answer turn-1" in str(result.state.content)
    store = PostgresStateStore(application.deps.sessionmaker)
    binding = await store.get_binding(
        Slot(
            thread=ThreadRef(channel=REVISION.channel, thread_id="thread"),
            account_id=str(ACCOUNT),
        )
    )
    assert binding is not None and binding.native_refs["session"] == prepared.session_ref.id
    rows = await store.read_events(prepared.session_ref.id)
    assert any(event.type == "session.turn_ended" for event in rows)
    assert (
        sum(req.method == "POST" and req.url.path.endswith("/events") for req in wire.requests) == 1
    )
    assert all(source.closed for source in wire.sources)
    assert clients and not any(client.is_closed() for client in clients), "one shared client"
    await application.deps.provider_clients.aclose()
    assert all(client.is_closed() for client in clients)
    assert not await store.pending_outbox()  # settled at $0 infrastructure, none left pending


async def test_a_shared_turn_runs_without_any_caller_mcp_credential(
    application: ProviderPreparationRequest,
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    manifest(monkeypatch, tmp_path / "runtime.json", [entry()])
    shared = replace(
        application, admission=replace(application.admission, shared_owner=uuid.uuid4())
    )
    runtime = build_openai_runtime(shared)
    assert runtime.mcp_secrets is None and runtime.end_of_turn is None
    assert runtime.controls.mcp_enabled is False
    assert build_openai_runtime(application).controls.mcp_enabled is None


async def test_a_channels_own_deployment_attaches_its_channel_skills(
    application: ProviderPreparationRequest,
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    """A channel-origin plan carries the channel's custom skills; one over the limit stays out."""
    from anthropic.types.beta import BetaManagedAgentsCustomSkill
    from daimon.core.stores.domain import SkillSizeRow
    from daimon.core.stores.skill_copies import put_skill_size
    from daimon.core.turn import session_skills
    from mux.contracts.ids import SkillRef

    manifest(monkeypatch, tmp_path / "runtime.json", [entry()])
    monkeypatch.setenv("N4_OFFLINE_OPENAI_KEY", "offline-only")
    async with application.deps.sessionmaker() as db, db.begin():
        await make_tenant(db, id=TENANT)
        for skill_id, size in (("skill_team", 10), ("skill_huge", 29 * 1024 * 1024)):
            # Measured before: no download needed.
            await put_skill_size(
                db,
                SkillSizeRow(
                    tenant_id=TENANT,
                    skill_id=skill_id,
                    version="7",
                    name=skill_id,
                    total_bytes=size,
                    largest_file_bytes=size,
                    file_count=1,
                    text_only=True,
                ),
            )
    copied: list[tuple[SkillRef, ...]] = []

    async def copy(
        *_: object, pins: tuple[SkillRef, ...], **__: object
    ) -> tuple[tuple[SkillRef, ...], tuple[str, ...]]:
        copied.append(pins)
        return tuple(SkillRef(id=f"copy-{pin.id}", version="1") for pin in pins), ()

    monkeypatch.setattr(session_skills, "copy_skills", copy)
    channel = tuple(
        BetaManagedAgentsCustomSkill(type="custom", skill_id=skill_id, version="7")
        for skill_id in ("skill_team", "skill_huge")
    )
    request = replace(application, admission=replace(application.admission, channel_skills=channel))
    runtime = build_channel_runtime(request)
    assert isinstance(runtime, OpenAIHostRuntime), "the channel's OpenAI deployment"
    plan = await runtime.session_plan(request)
    assert copied == [(SkillRef(id="skill_team", version="7"),)], "only the one that fits"
    assert plan.skills == (SkillRef(id="copy-skill_team", version="1"),), "attached per session"
    async with application.deps.sessionmaker.begin() as db:
        notices = await take_agent_notices(
            db,
            tenant_id=TENANT,
            platform="slack",
            thread_id="thread",
            agent_id=request.admission.agent.id,
            since=datetime.now(UTC) - timedelta(minutes=1),
        )
    assert len(notices) == 1 and "`skill_huge`" in notices[0], "the agent hears what is missing"


async def test_copy_skills_when_one_archive_is_bad_then_copies_the_rest_and_names_it(
    application: ProviderPreparationRequest, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A refused or unreadable skill is a named loss of that skill alone, never a failed reply."""
    import io
    import zipfile

    from daimon.core.turn import session_skills
    from mux.contracts.ids import SkillRef

    async with application.deps.sessionmaker() as db, db.begin():
        await make_tenant(db, id=TENANT)
    good = io.BytesIO()
    with zipfile.ZipFile(good, "w") as archive:
        archive.writestr("SKILL.md", "---\nname: team\ndescription: d\n---\nbody")

    async def download(_: object, *, skill_id: str, **__: object) -> bytes:
        return good.getvalue() if skill_id == "skill_team" else b"not an archive"

    class Created(SimpleNamespace):
        pass

    class Skills:
        async def create(self, *_: object, **__: object) -> Created:
            return Created(id="copy-team", latest_version=Created(version="1"))

    monkeypatch.setattr(session_skills, "download_skill_version", download)
    copies, losses = await session_skills.copy_skills(
        application.deps.sessionmaker,
        application.deps.anthropic,
        cast(Any, Skills()),
        scope=SCOPE,
        tenant_id=TENANT,
        profile=PERSISTENT_WORKSPACE,
        account_scope_id="project",
        pins=(SkillRef(id="skill_bad", version="7"), SkillRef(id="skill_team", version="7")),
    )
    assert copies == (SkillRef(id="copy-team", version="1"),), "the readable skill still copies"
    assert losses == ("skill:skill_bad",), "the bad one is named, not raised"


@pytest.mark.parametrize(
    "stale_version",
    ["7", "7+plain-frontmatter"],
    ids=["before-plain-frontmatter", "before-escape-free-frontmatter"],
)
async def test_copy_skills_when_an_openai_copy_predates_plain_frontmatter_then_uploads_anew(
    application: ProviderPreparationRequest, monkeypatch: pytest.MonkeyPatch, stale_version: str
) -> None:
    """A copy uploaded by an earlier `plain_manifest` may be refused by every session
    ("archive metadata does not match its Skills API version"), so it is not reused."""
    import io
    import zipfile

    from daimon.core.stores.domain import SkillCopyRow
    from daimon.core.stores.skill_copies import put_skill_copy
    from daimon.core.turn import session_skills
    from mux.contracts.ids import SkillRef

    async with application.deps.sessionmaker() as db, db.begin():
        await make_tenant(db, id=TENANT)
        await put_skill_copy(
            db,
            SkillCopyRow(
                tenant_id=TENANT,
                provider="openai",
                account_scope_id="project",
                skill_id="skill_team",
                version=stale_version,
                copy_id="copy-stale",
                copy_version="1",
            ),
        )
    archive_bytes = io.BytesIO()
    with zipfile.ZipFile(archive_bytes, "w") as archive:
        archive.writestr("SKILL.md", "---\nname: team\ndescription: d\n---\nbody")

    async def download(*_: object, **__: object) -> bytes:
        return archive_bytes.getvalue()

    class Created(SimpleNamespace):
        pass

    class Skills:
        async def create(self, *_: object, **__: object) -> Created:
            return Created(id="copy-plain", latest_version=Created(version="1"))

    monkeypatch.setattr(session_skills, "download_skill_version", download)
    copies, _ = await session_skills.copy_skills(
        application.deps.sessionmaker,
        application.deps.anthropic,
        cast(Any, Skills()),
        scope=SCOPE,
        tenant_id=TENANT,
        profile=PERSISTENT_WORKSPACE,
        account_scope_id="project",
        pins=(SkillRef(id="skill_team", version="7"),),
    )
    assert copies == (SkillRef(id="copy-plain", version="1"),), "the stale copy is not reused"


@pytest.mark.parametrize(
    ("retryable", "outcome"), [(True, "retried"), (False, "named")], ids=["retryable", "permanent"]
)
async def test_copy_skills_when_an_upload_fails_then_only_a_permanent_error_is_a_loss(
    application: ProviderPreparationRequest,
    monkeypatch: pytest.MonkeyPatch,
    retryable: bool,
    outcome: str,
) -> None:
    """A transient upload error retries with the reply; a permanent one names the skill."""
    import io
    import zipfile

    from daimon.core.turn import session_skills
    from mux.contracts.ids import SkillRef
    from mux.errors import ProviderError

    async with application.deps.sessionmaker() as db, db.begin():
        await make_tenant(db, id=TENANT)
    archive_bytes = io.BytesIO()
    with zipfile.ZipFile(archive_bytes, "w") as archive:
        archive.writestr("SKILL.md", "---\nname: team\ndescription: d\n---\nbody")

    async def download(*_: object, **__: object) -> bytes:
        return archive_bytes.getvalue()

    class Skills:
        async def create(self, *_: object, **__: object) -> object:
            raise ProviderError("overloaded", retryable=retryable, native_code="503")

    monkeypatch.setattr(session_skills, "download_skill_version", download)
    call = session_skills.copy_skills(
        application.deps.sessionmaker,
        application.deps.anthropic,
        cast(Any, Skills()),
        scope=SCOPE,
        tenant_id=TENANT,
        profile=PERSISTENT_WORKSPACE,
        account_scope_id="project",
        pins=(SkillRef(id="skill_team", version="7"),),
    )
    if outcome == "retried":
        with pytest.raises(ProviderError):
            await call
        return
    copies, losses = await call
    assert (copies, losses) == ((), ("skill:skill_team",)), "a permanent refusal is a named loss"


@pytest.mark.parametrize(
    ("named", "made_in", "header"),
    [
        (None, "daimon-deployment", None),
        ("proj_new", "proj_new", "proj_new"),
        ("proj_new", "daimon-deployment", None),
    ],
    ids=["unset", "named", "made-before-naming"],
)
async def test_usage_reads_name_the_project_a_code_default_session_was_made_in(
    monkeypatch: pytest.MonkeyPatch, named: str | None, made_in: str, header: str | None
) -> None:
    """Late usage and erasure reach a code-default session with the deployment key: in the
    named project by naming it, under the fixed label with no header, as before."""
    from daimon.core.turn.openai_deployment import usage_transport

    from .test_openai_runtime_transport import clients_for

    seen: list[httpx.Request] = []

    def answer(request: httpx.Request) -> httpx.Response:
        seen.append(request)
        return httpx.Response(200, json={"id": "session"})

    clients_for(monkeypatch, answer)
    monkeypatch.delenv("DAIMON_TURN__PROVIDER_RUNTIME_FILE", raising=False)
    monkeypatch.setenv("DAIMON_CHANNEL_OPENAI_KEY", "offline")
    transport = usage_transport("tenant", PROFILE, made_in, openai_project=named)
    assert transport is not None, "the deployment key reads its own sessions"
    await transport.request("GET", "/agents/sessions/session")
    assert seen[0].headers.get("OpenAI-Project") == header, "the session's project is named"
    assert usage_transport("tenant", PROFILE, "proj_other", openai_project=named) is None, (
        "a project neither labelled nor named has no key"
    )
