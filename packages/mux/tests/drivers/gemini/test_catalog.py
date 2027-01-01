"""Opt-in native managed-agent compiler/readback, never a live cell certificate."""

from __future__ import annotations

import json
import os
from collections.abc import Iterator, Mapping
from typing import NoReturn, cast

import httpx
import pytest
from mux.contracts.actions import UserMessage
from mux.contracts.events import TextPart
from mux.contracts.extensions import ExtensionConfig
from mux.contracts.ids import ChannelRef, ModelRef, PageRequest, ThreadRef
from mux.contracts.resources import (
    AgentFilter,
    EnvironmentSpec,
    MCPConnection,
    SessionSpec,
    ToolSpec,
)
from mux.drivers.gemini import GeminiCatalogAdapter, GeminiManagedAgents
from mux.drivers.gemini.catalog import creation_digest
from mux.drivers.gemini.core import GeminiAgents, compile_agent
from mux.drivers.gemini.mcp_auth import validate_intent
from mux.drivers.gemini.transport import Object
from mux.errors import OperationConflict, ProviderError, ScopeViolation, UnsupportedCapability
from mux.profiles.gemini import CONTAINED_TOOLS, OPT_IN_MODELS, SESSION_NAMESPACE
from mux.state.memory import MemoryStateStore
from mux.testing.drivers.gemini.catalog_wire import (
    SCOPE,
    WORKSPACE,
    Case,
    bundle,
    replay_client,
    spec,
)
from mux.testing.drivers.gemini.catalog_wire import (
    case as case,
)
from mux.testing.drivers.gemini.edge import Edge
from mux.testing.drivers.gemini.fake import FakeTransport, MemoryStorage
from pydantic import TypeAdapter

from .test_dispatch import Check

_OBJECT: TypeAdapter[Object] = TypeAdapter(Object)


async def test_native_catalog_create_uses_real_sdk_and_independent_get(case: Case) -> None:
    made = await case.driver.agents.create(SCOPE, spec(), key="create:source")
    adapter = case.driver.catalog_adapter
    assert adapter is not None
    expected = await adapter.compile(SCOPE, spec(), id_=made.ref.id)
    assert [r.method for r in case.wire.requests] == ["POST", "GET"]
    assert (
        case.wire.requests[0].content
        == json.dumps(expected, ensure_ascii=False, separators=(",", ":")).encode()
    )
    assert expected["tools"] == [{"type": "code_execution"}]
    assert made.revision.native is None  # No fictional provider version.
    assert made.ref.id in case.wire.agents
    assert made.spec.metadata == spec().metadata  # Host-only intent, not provider metadata.
    assert await adapter.verify(SCOPE, made) == made
    assert not case.interactions.requests


async def test_default_false_keeps_existing_inline_port_and_never_calls_native(case: Case) -> None:
    driver = GeminiManagedAgents(
        case.interactions,
        storage=MemoryStorage(),
        state_store=MemoryStateStore(),
        account_scope_id=WORKSPACE,
        resource_catalog_transport=case.native,
    )
    assert driver.catalog_adapter is None and type(driver.agents) is GeminiAgents
    made = await driver.agents.create(SCOPE, spec(), key="default")
    assert made.native is None
    assert not case.wire.requests
    disabled = GeminiCatalogAdapter(case.interactions, case.storage, WORKSPACE, case.native)
    with pytest.raises(UnsupportedCapability, match="gemini_resource_catalog"):
        await disabled.create(SCOPE, spec(), key="disabled")
    assert not case.wire.requests


def test_enabled_requires_explicit_transport_without_allocating_sdk() -> None:
    with pytest.raises(UnsupportedCapability, match="gemini_resource_catalog_transport"):
        GeminiManagedAgents(
            FakeTransport(),
            storage=MemoryStorage(),
            state_store=MemoryStateStore(),
            account_scope_id=WORKSPACE,
            resource_catalog_enabled=True,
        )


@pytest.mark.parametrize("flag", [1, "true", None])
def test_catalog_capability_is_an_explicit_bool(flag: object) -> None:
    with pytest.raises(ValueError, match="explicit bool"):
        GeminiManagedAgents(
            FakeTransport(),
            storage=MemoryStorage(),
            state_store=MemoryStateStore(),
            account_scope_id=WORKSPACE,
            resource_catalog_enabled=cast(bool, flag),
        )


async def test_restart_reconciles_accepted_lost_post_by_get_without_resending(case: Case) -> None:
    case.wire.lose_post = True
    with pytest.raises(ProviderError):
        await case.driver.agents.create(SCOPE, spec(), key="lost-post")
    async with case.storage.transaction() as records:
        assert records.creations and not records.agents
    restarted = GeminiManagedAgents(
        case.interactions,
        storage=case.storage,
        state_store=MemoryStateStore(),
        account_scope_id=WORKSPACE,
        resource_catalog_enabled=True,
        resource_catalog_transport=case.native,
    )
    made = await restarted.agents.create(SCOPE, spec(), key="lost-post")
    assert [r.method for r in case.wire.requests] == ["POST", "GET"]
    assert made.ref.id in case.wire.agents
    with pytest.raises(OperationConflict):
        await restarted.agents.create(SCOPE, spec(name="changed"), key="lost-post")
    assert [r.method for r in case.wire.requests] == ["POST", "GET"]


async def test_unverified_get_keeps_fence_without_fabricating_agent(case: Case) -> None:
    case.wire.lose_post = True
    with pytest.raises(ProviderError):
        await case.driver.agents.create(SCOPE, spec(), key="unknown")
    case.wire.agents.clear()
    with pytest.raises(ProviderError) as error:
        await case.driver.agents.create(SCOPE, spec(), key="unknown")
    assert error.value.native_code == "catalog_create_unverified"
    assert [r.method for r in case.wire.requests] == ["POST", "GET"]
    async with case.storage.transaction() as records:
        assert records.creations and not records.agents


async def test_an_agent_google_no_longer_has_is_made_again_under_its_id(case: Case) -> None:
    """The key moved to another Google project: the verified definition is posted again."""
    made = await case.driver.agents.create(SCOPE, spec(), key="moved")
    adapter = case.driver.catalog_adapter
    assert adapter is not None
    posted = case.wire.agents[made.ref.id]
    case.wire.agents.clear()
    case.wire.requests.clear()

    # A read never makes it again: absence alone cannot certify an agent.
    with pytest.raises(ProviderError) as error:
        await adapter.retrieve(SCOPE, made.ref)
    assert error.value.category == "not_found"
    assert await adapter.restore(SCOPE, made.ref) is True

    assert [r.method for r in case.wire.requests] == ["GET", "GET", "POST", "GET"]
    assert case.wire.agents == {made.ref.id: posted}
    assert await adapter.retrieve(SCOPE, made.ref) == made
    case.wire.requests.clear()
    assert await adapter.restore(SCOPE, made.ref) is False
    assert [r.method for r in case.wire.requests] == ["GET"]


async def test_a_concurrent_remake_of_a_missing_agent_reads_the_winner(case: Case) -> None:
    made = await case.driver.agents.create(SCOPE, spec(), key="raced")
    adapter = case.driver.catalog_adapter
    assert adapter is not None
    case.wire.unseen_once.add(made.ref.id)
    case.wire.requests.clear()

    assert await adapter.restore(SCOPE, made.ref) is True

    # The create answered conflict: another call made it first, and the readback checks it.
    assert [r.method for r in case.wire.requests] == ["GET", "POST", "GET"]


async def test_a_refused_agent_read_is_not_taken_as_missing(case: Case) -> None:
    made = await case.driver.agents.create(SCOPE, spec(), key="refused")
    adapter = case.driver.catalog_adapter
    assert adapter is not None
    case.wire.get_status = 403
    case.wire.requests.clear()
    with pytest.raises(ProviderError) as error:
        await adapter.restore(SCOPE, made.ref)
    assert error.value.category == "permission"
    assert [r.method for r in case.wire.requests] == ["GET"]


@pytest.mark.parametrize(
    "field",
    [
        "id",
        "base_agent",
        "agent_config",
        "tools",
        "base_environment",
        "description",
        "system_instruction",
    ],
)
async def test_native_readback_drift_refuses_instead_of_echoing_catalog(
    case: Case, field: str
) -> None:
    made = await case.driver.agents.create(SCOPE, spec(), key="drift")
    case.wire.get_changes[field] = None
    with pytest.raises(ProviderError) as error:
        await case.driver.agents.retrieve(SCOPE, made.ref)
    assert error.value.category == "conflict"
    assert len([r for r in case.wire.requests if r.method == "POST"]) == 1


async def test_sparse_null_sdk_ack_and_nullable_metadata_do_not_require_native_refs(
    case: Case,
) -> None:
    case.wire.sparse_ack = True
    requested = spec().model_copy(update={"description": None, "system": None, "tools": ()})
    case.wire.get_changes = {"description": None, "system_instruction": None, "metadata": None}
    made = await case.driver.agents.create(SCOPE, requested, key="nulls")
    assert made.spec == requested
    assert case.wire.agents[made.ref.id]["tools"] == []
    assert await case.driver.agents.retrieve(SCOPE, made.ref) == made


async def test_recorded_empty_list_readback_reconciles_without_replaying_post(case: Case) -> None:
    # Recorded GET shape: id/base_agent/agent_config/system_instruction, with
    # tools omitted and base_environment containing only type.
    requested = spec().model_copy(update={"description": None, "tools": ()})
    case.wire.omit_empty_lists = True
    case.wire.lose_post = True
    with pytest.raises(ProviderError):
        await case.driver.agents.create(SCOPE, requested, key="empty-readback")
    made = await case.driver.agents.create(SCOPE, requested, key="empty-readback")
    assert await case.driver.agents.retrieve(SCOPE, made.ref) == made
    assert [r.method for r in case.wire.requests] == ["POST", "GET", "GET"]
    assert made.spec == requested
    assert case.driver.catalog_adapter is not None
    expected = await case.driver.catalog_adapter.compile(SCOPE, requested, id_=made.ref.id)
    assert expected["tools"] == []
    assert expected["base_environment"] == {"type": "remote", "sources": []}
    observed = await case.native.get_agent(made.ref.id)
    assert set(observed) == {
        "id",
        "base_agent",
        "agent_config",
        "system_instruction",
        "base_environment",
    }
    assert observed["base_agent"] == expected["base_agent"]
    assert observed["agent_config"] == expected["agent_config"]
    assert observed["base_environment"] == {"type": "remote"}


@pytest.mark.parametrize(
    "change",
    [
        {"tools": [{"type": "code_execution"}]},
        {"tools": None},
        {"base_environment": {"type": "remote", "unknown": []}},
        {"base_environment": {"type": "remote", "sources": [{"target": "/extra"}]}},
        {"base_environment": {"type": "remote", "sources": None}},
        {"base_environment": {}},
    ],
)
async def test_empty_list_omission_does_not_hide_added_or_unknown_capabilities(
    case: Case, change: Object
) -> None:
    requested = spec().model_copy(update={"description": None, "tools": ()})
    case.wire.omit_empty_lists = True
    made = await case.driver.agents.create(SCOPE, requested, key="empty-negative")
    case.wire.get_changes = change
    with pytest.raises(ProviderError, match="catalog_native_definition_drift"):
        await case.driver.agents.retrieve(SCOPE, made.ref)
    assert [r.method for r in case.wire.requests] == ["POST", "GET", "GET"]


@pytest.mark.parametrize("missing", ["tools", "sources"])
async def test_missing_nonempty_list_still_refuses(case: Case, missing: str) -> None:
    pin = await case.driver.skills.create(SCOPE, bundle(), key="mounted-skill")
    assert pin.latest_version is not None
    made = await case.driver.agents.create(
        SCOPE, spec(pins=(pin.latest_version,)), key="nonempty-readback"
    )
    body = case.wire.agents[made.ref.id]
    if missing == "tools":
        del body["tools"]
    else:
        environment = body["base_environment"]
        assert isinstance(environment, dict)
        del environment["sources"]
    with pytest.raises(ProviderError, match="catalog_native_definition_drift"):
        await case.driver.agents.retrieve(SCOPE, made.ref)


@pytest.mark.parametrize(
    "target", ["tenant_id", "account_id", "account_scope_id", "provider", "kind"]
)
async def test_foreign_native_reference_refuses_before_readback(case: Case, target: str) -> None:
    made = await case.driver.agents.create(SCOPE, spec(), key="scope")
    count = len(case.wire.requests)
    wrong = made.ref.model_copy(update={target: "other"})
    with pytest.raises(ScopeViolation):
        await case.driver.agents.retrieve(SCOPE, wrong)
    assert len(case.wire.requests) == count


@pytest.mark.parametrize("bad", ["model", "pro", "latest", "digest", "credentials", "tool"])
async def test_unsupported_authored_intent_refuses_before_native_post(case: Case, bad: str) -> None:
    requested = spec()
    if bad == "model":
        requested = requested.model_copy(
            update={"model": ModelRef(provider="anthropic", id="claude-haiku-4-5-20251001")}
        )
    elif bad == "pro":
        requested = requested.model_copy(
            update={"model": ModelRef(provider="gemini", id="gemini-3.5-pro")}
        )
    elif bad == "credentials":
        requested = requested.model_copy(
            update={
                "mcp_servers": (
                    MCPConnection(
                        name="mcp", url="https://mcp.invalid", credential_ref="credential:owned"
                    ),
                )
            }
        )
    elif bad == "tool":
        requested = requested.model_copy(update={"tools": (ToolSpec(name="bash", kind="builtin"),)})
    else:
        skill = await case.driver.skills.create(SCOPE, bundle(), key="skill")
        assert skill.latest_version is not None
        pin = skill.latest_version.model_copy(
            update={"version": "latest"} if bad == "latest" else {"digest": "wrong"}
        )
        requested = requested.model_copy(update={"skills": (pin,)})
    with pytest.raises(UnsupportedCapability):
        await case.driver.agents.create(SCOPE, requested, key="refusal")
    assert not case.wire.requests


@pytest.mark.parametrize("model", OPT_IN_MODELS)
async def test_opt_in_model_is_an_allowed_native_catalog_model(case: Case, model: str) -> None:
    requested = spec().model_copy(update={"model": ModelRef(provider="gemini", id=model)})
    made = await case.driver.agents.create(SCOPE, requested, key=f"create:{model}")
    posted = _OBJECT.validate_json(case.wire.requests[0].content, strict=True)
    assert posted["agent_config"] == {"type": "antigravity", "model": model}
    assert made.spec.model.id == model


@pytest.mark.parametrize(
    "near",
    [
        "gemini-4-argon-preview",
        "gemini-4",
        "gemini-4-carbon-latest",
        "gemini-4-hydrogen-preview",
        "gemini-4-neon-preview",
        "gemini-neon",
        "gemini-4-helium",
        "gemini-helium-preview",
    ],
)
async def test_opt_in_near_miss_ids_refuse_before_native_post(case: Case, near: str) -> None:
    requested = spec().model_copy(update={"model": ModelRef(provider="gemini", id=near)})
    with pytest.raises(UnsupportedCapability):
        await case.driver.agents.create(SCOPE, requested, key="near")
    assert not case.wire.requests


async def test_copy_preserves_concrete_bundle_bytes_and_old_pin_after_publish(case: Case) -> None:
    source = await case.driver.skills.create(SCOPE, bundle(), key="skill:source")
    assert source.latest_version is not None
    original = source.latest_version
    made = await case.driver.agents.create(SCOPE, spec(pins=(original,)), key="agent:source")
    copied = await case.driver.skills.create(SCOPE, bundle(), key="skill:copy")
    assert copied.latest_version is not None and copied.id != source.id
    forked = await case.driver.agents.create(
        SCOPE, spec(name="fork", pins=(copied.latest_version,)), key="agent:fork"
    )
    await case.driver.skills.publish_version(
        SCOPE, source.id, bundle(b"# Changed\n"), key="skill:v2"
    )
    assert made.spec.skills == (original,)
    assert await case.driver.agents.retrieve(SCOPE, made.ref) == made
    assert await case.driver.agents.retrieve(SCOPE, forked.ref) == forked
    old_sources = _OBJECT.validate_python(case.wire.agents[made.ref.id]["base_environment"])[
        "sources"
    ]
    copied_sources = _OBJECT.validate_python(case.wire.agents[forked.ref.id]["base_environment"])[
        "sources"
    ]
    assert isinstance(old_sources, list) and isinstance(copied_sources, list)
    assert [_OBJECT.validate_python(s)["content"] for s in old_sources] == [
        _OBJECT.validate_python(s)["content"] for s in copied_sources
    ]
    assert all(source.id in str(_OBJECT.validate_python(s)["target"]) for s in old_sources)
    assert all(copied.id in str(_OBJECT.validate_python(s)["target"]) for s in copied_sources)


@pytest.mark.parametrize(
    ("base", "kept"),
    [("antigravity-preview-05-2026", True), ("antigravity-preview-01-2026", False)],
)
async def test_an_agent_made_on_an_earlier_base_agent_keeps_it(
    case: Case, base: str, kept: bool
) -> None:
    """Moving BASE_AGENT leaves agents Google holds on a known earlier one running."""
    made = await case.driver.agents.create(SCOPE, spec(), key="earlier-base")
    async with case.storage.transaction() as records:
        native = cast(dict[str, dict[str, str]], records.agents[made.ref.id].native)
        native["definition"]["base_agent"] = base
    case.wire.agents[made.ref.id]["base_agent"] = base
    if kept:
        assert (await case.driver.agents.retrieve(SCOPE, made.ref)).ref == made.ref
    else:
        with pytest.raises(ProviderError, match="catalog_compiler_drift"):
            await case.driver.agents.retrieve(SCOPE, made.ref)


async def test_a_create_begun_on_an_earlier_base_agent_finishes_on_it(case: Case) -> None:
    """A restart mid-create across the move keeps the base agent Google already holds."""
    case.wire.lose_post = True
    with pytest.raises(ProviderError):
        await case.driver.agents.create(SCOPE, spec(), key="begun")
    async with case.storage.transaction() as records:
        ((key, (principal, _, id_)),) = records.creations.items()
        held = {**case.wire.agents[id_], "base_agent": "antigravity-preview-05-2026"}
        records.creations[key] = principal, creation_digest(spec(), held), id_
    case.wire.agents[id_] = held
    made = await case.driver.agents.create(SCOPE, spec(), key="begun")
    assert (await case.driver.agents.retrieve(SCOPE, made.ref)).ref == made.ref


def test_a_thread_saved_on_an_earlier_base_agent_moves_to_the_current_one() -> None:
    """Its next turn sends BASE_AGENT. Nothing else may differ, and no unknown agent."""
    helium = ModelRef(provider="gemini", id="gemini-helium")
    expected = compile_agent(spec().model_copy(update={"model": helium}))
    old = {**expected, "agent": "antigravity-preview-05-2026"}
    validate_intent(old, expected, (), enabled=False)
    for saved in ({**old, "system_instruction": "changed"}, {**old, "agent": "antigravity-x"}):
        with pytest.raises(UnsupportedCapability, match="changed_mcp_request_intent"):
            validate_intent(saved, expected, (), enabled=False)


async def test_local_bundle_drift_refuses_before_native_read(case: Case) -> None:
    skill = await case.driver.skills.create(SCOPE, bundle(), key="bundle-drift")
    assert skill.latest_version is not None and skill.latest_version.version is not None
    made = await case.driver.agents.create(
        SCOPE, spec(pins=(skill.latest_version,)), key="bundle-agent"
    )
    async with case.storage.transaction() as records:
        records.skills[skill.id].bundles[skill.latest_version.version] = bundle(b"# Forged\n")
    before = len(case.wire.requests)
    with pytest.raises(ProviderError, match="catalog_skill_drift"):
        await case.driver.agents.retrieve(SCOPE, made.ref)
    assert len(case.wire.requests) == before


async def test_named_agent_cannot_silently_enter_inline_session_plan(case: Case) -> None:
    made = await case.driver.agents.create(SCOPE, spec(), key="native")
    environment = await case.driver.environments.create(
        SCOPE, EnvironmentSpec(name="inline"), key="env"
    )
    with pytest.raises(UnsupportedCapability, match="named_agent_session_plan"):
        await case.driver.sessions.create(
            SCOPE,
            SessionSpec(
                agent=made.ref,
                agent_revision=made.revision,
                environment=environment.ref,
                config_revision=1,
                extensions={
                    "gemini.session": ExtensionConfig(
                        namespace="gemini.session",
                        version=1,
                        value={
                            "thread": ThreadRef(
                                channel=ChannelRef(
                                    tenant_id=SCOPE.tenant_id,
                                    platform="discord",
                                    channel_id="channel",
                                ),
                                thread_id="thread",
                            ).model_dump(mode="json"),
                            "binding_id": "binding",
                        },
                    )
                },
            ),
            key="session",
        )
    assert not case.interactions.requests


async def test_named_session_creates_and_reuses_an_environment_without_uploads(case: Case) -> None:
    agent_spec = spec().model_copy(
        update={"mcp_servers": (MCPConnection(name="own", url="https://tools.invalid/mcp"),)}
    )
    agent = await case.driver.agents.create(SCOPE, agent_spec, key="named")
    driver = GeminiManagedAgents(
        case.interactions,
        storage=case.storage,
        state_store=MemoryStateStore(),
        account_scope_id=WORKSPACE,
        native_agent=agent,
    )
    thread = ThreadRef(
        channel=ChannelRef(tenant_id=SCOPE.tenant_id, platform="discord", channel_id="channel"),
        thread_id="thread",
    )
    session_spec = SessionSpec(
        agent=agent.ref,
        agent_revision=agent.revision,
        config_revision=1,
        extensions={
            SESSION_NAMESPACE: ExtensionConfig(
                namespace=SESSION_NAMESPACE,
                version=1,
                value={
                    "thread": thread.model_dump(mode="json"),
                    "binding_id": "binding",
                    CONTAINED_TOOLS: {"own": ["a"]},
                },
            )
        },
    )
    # A session of contained tools is made only through a check.
    vars(case.interactions)["dispatch_check"] = Check(Edge())
    session = await driver.sessions.create(SCOPE, session_spec, key="session")
    replay = await driver.sessions.create(SCOPE, session_spec, key="session")
    assert replay.ref == session.ref
    assert list(case.interactions.environments) == ["environment-1"]
    assert case.interactions.uploads == []
    async with case.storage.read() as records:
        assert records.sessions[session.ref.id].environment_id == "environment-1"
    case.interactions.responses.append(
        {"id": "interaction", "status": "completed", "environment_id": "environment-1", "steps": []}
    )
    await driver.events.send(
        SCOPE, session.ref, (UserMessage(content=(TextPart(text="hello"),)),), key="send"
    )
    (posted,) = case.interactions.requests
    assert posted["agent"] == agent.ref.id
    assert posted["environment"] == "environment-1"
    assert posted["tools"] == [
        {
            "type": "mcp_server",
            "name": "own",
            "url": "https://tools.invalid/mcp",
            "allowed_tools": [{"mode": "auto", "tools": ["a"]}],
        }
    ]


async def test_adapter_lists_only_owned_native_definitions_and_verifies_each(case: Case) -> None:
    made = await case.driver.agents.create(SCOPE, spec(), key="owned")
    inline = GeminiAgents(case.interactions, case.storage, WORKSPACE)
    await inline.create(SCOPE, spec(name="inline"), key="inline")
    page = await case.driver.agents.list(SCOPE, filters=AgentFilter(), page=PageRequest())
    assert page.data == (made,)
    assert [r.method for r in case.wire.requests] == ["POST", "GET", "GET"]


class NamesOnly(Mapping[str, str]):
    def __init__(self, name: str) -> None:
        self.name = name

    def __iter__(self) -> Iterator[str]:
        return iter((self.name,))

    def __len__(self) -> int:
        return 1

    def __getitem__(self, key: str) -> str:
        raise AssertionError("read ambient value")


@pytest.mark.parametrize(
    "name",
    [
        "GOOGLE_API_KEY",
        "GEMINI_FUTURE_KEY",
        "OPENAI_API_KEY",
        "ANTHROPIC_API_KEY",
        "SSLKEYLOGFILE",
        "HTTPS_PROXY",
    ],
)
def test_sdk_replay_refuses_present_names_before_any_value_or_allocation(
    name: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    def forbidden(*args: object, **kwargs: object) -> NoReturn:
        raise AssertionError("allocated SDK/HTTP client")

    wire = httpx.MockTransport(lambda _: httpx.Response(500))
    with monkeypatch.context() as patch:
        patch.setattr(os, "environ", NamesOnly(name))
        patch.setattr("google.genai.Client", forbidden)
        patch.setattr(httpx, "Client", forbidden)
        patch.setattr(httpx, "AsyncClient", forbidden)
        with pytest.raises(ValueError, match="ambient SDK"):
            replay_client(wire)


async def test_catalog_reads_never_wait_behind_the_accounts_records_writer(case: Case) -> None:
    """Smoke 4681c13f PRE SYNXB1: preparation's agent-catalog retrieve took the records
    write transaction and waited out its bound behind another copy's writer
    (gemini_state:records), failing the hand-off turn. Catalog reads use the
    committed snapshot."""
    import asyncio

    made = await case.driver.agents.create(SCOPE, spec(), key="create:source")
    adapter = case.driver.catalog_adapter
    assert adapter is not None
    held, release = asyncio.Event(), asyncio.Event()

    async def writer() -> None:
        async with case.storage.transaction():
            held.set()
            await release.wait()

    task = asyncio.create_task(writer())
    await held.wait()
    try:
        assert await asyncio.wait_for(case.driver.agents.retrieve(SCOPE, made.ref), 2) == made
        assert await asyncio.wait_for(adapter.verify(SCOPE, made), 2) == made
        listed = await asyncio.wait_for(
            case.driver.agents.list(SCOPE, filters=AgentFilter(), page=PageRequest()), 2
        )
        assert [agent.ref for agent in listed.data] == [made.ref]
    finally:
        release.set()
        await task
