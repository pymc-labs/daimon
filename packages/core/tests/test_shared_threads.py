"""Opt-in shared threads (M1): C01, C14, C15, C16, cross-tenant, legacy invisibility,
SYS-047/048 first, and the concurrent first turn.

C15 and C16 are checked here on Daimon's own Anthropic port
(`daimon.core.mux_backend.managed_agents`); the mux conformance runner does
not register an Anthropic driver yet.
"""

from __future__ import annotations

import asyncio
import inspect
import json
import re
import uuid
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from pathlib import Path
from typing import Any

import httpx
import pytest
from anthropic import AsyncAnthropic
from anthropic.types.beta import BetaEnvironment, BetaManagedAgentsAgent
from anthropic.types.beta.sessions.beta_managed_agents_span_model_request_end_event import (
    BetaManagedAgentsSpanModelRequestEndEvent,
)
from daimon.core.access_policy import ChannelRule, TenantAccessPolicy
from daimon.core.channel_backend import (
    channel_ref,
    current_backend_and_sharing,
    record_born_backend,
    set_channel_backend,
)
from daimon.core.config import McpSettings, load_turn_settings
from daimon.core.credential_requests import mint_request_token
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.mux_backend import managed_agents
from daimon.core.scope import DeploymentDefault, ResolvedConfig
from daimon.core.shared_threads import (
    SharedThread,
    count_recent_shared_threads,
    may_have_shared_binding,
    record_shared_binding,
    shared_owner,
    shared_slot,
)
from daimon.core.stores import credential_requests as requests_store
from daimon.core.stores import mcp_oauth_flows as flows_store
from daimon.core.stores import mux_state, tenant_ledger, usage_events
from daimon.core.stores.access_policy import set_access_policy
from daimon.core.stores.domain import TenantRow
from daimon.core.stores.thread_sessions import get_live_thread_session
from daimon.core.turn.admission import Admission
from daimon.core.turn.deps import TurnDeps
from daimon.core.turn.errors import AdmissionDenied
from daimon.core.turn.prepare import (  # pyright: ignore[reportPrivateUsage]
    PreparedTurn,
    _shared_thread,
    bind_session,
)
from daimon.testing.builders import admit_chat, new_thread_session, plain_turn_deps
from daimon.testing.factories import (
    make_account,
    make_ledger_entry,
    make_tenant,
    make_tenant_config,
)
from daimon.testing.ma import resolved_agent_env_router
from daimon.testing.ma_models import ma_agent, ma_environment
from daimon.testing.stored_rows import mark_flow_completed
from mux.contracts.config import (
    BackendConfig,
    CapabilityRequirement,
    ConfigRevision,
    resolve_default,
)
from mux.contracts.ids import ResourceRef, Scope
from mux.contracts.resources import ProviderBinding
from mux.drivers.gemini.flash import FLASH_PRIMARY
from mux.errors import (
    BindingConflict,
    ExtensionVersionError,
    MigrationUnsupported,
    UnsupportedCapability,
)
from mux.profiles import INLINE_REUSE, LOOP, MANAGED_AGENTS, PERSISTENT_WORKSPACE
from mux.testing.drivers.anthropic.ma import (
    MARouter,
    build_fake_anthropic,
    make_fake_memory_store_handler,
)
from mux.testing.drivers.anthropic.ma_models import ma_model_usage
from sqlalchemy import event, text
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine, AsyncSession, async_sessionmaker

_NOW = datetime(2026, 10, 10, tzinfo=UTC)
_SHARED = BackendConfig(thread_mode="shared")


class _Fake:
    """MA for `create_session`: memory store, vaults with their credentials and
    session create; records requests. Credential tokens are kept apart in
    `tokens`, as MA never returns them."""

    def __init__(self) -> None:
        self.requests: list[httpx.Request] = []
        self.sessions = 0
        self.created: dict[str, dict[str, object]] = {}
        self.vaults: dict[str, dict[str, Any]] = {}
        self.credentials: dict[str, dict[str, dict[str, Any]]] = {}
        self.tokens: dict[str, str] = {}
        self.router = MARouter()
        memory = make_fake_memory_store_handler()
        self.router.add("POST", r"/v1/memory_stores", lambda request, _m: memory(request))
        self.router.add("POST", r"/v1/vaults$", self._vault)
        self.router.add(
            "GET",
            r"/v1/vaults$",
            lambda _request, _m: httpx.Response(
                200, json={"data": list(self.vaults.values()), "next_page": None}
            ),
        )
        self.router.add(
            "GET",
            r"/v1/vaults/(?P<vid>[^/]+)$",
            lambda _request, match: httpx.Response(200, json=self.vaults[match["vid"]]),
        )
        self.router.add("POST", r"/v1/vaults/[^/]+/archive", self._vault)
        self.router.add(
            "GET",
            r"/v1/vaults/(?P<vid>[^/]+)/credentials",
            lambda _request, match: httpx.Response(
                200,
                json={
                    "data": list(self.credentials.get(match["vid"], {}).values()),
                    "next_page": None,
                },
            ),
        )
        self.router.add("POST", r"/v1/vaults/(?P<vid>[^/]+)/credentials$", self._credential)
        self.router.add(
            "POST", r"/v1/vaults/(?P<vid>[^/]+)/credentials/(?P<cid>[^/]+)$", self._credential
        )
        self.router.add(
            "DELETE", r"/v1/vaults/(?P<vid>[^/]+)/credentials/(?P<cid>[^/]+)$", self._delete
        )
        self.router.add("POST", r"/v1/sessions$", self._session)
        self.router.add(
            "POST",
            r"/v1/sessions/(?P<sid>[^/]+)/archive$",
            lambda _request, match: httpx.Response(200, json=self.created[match["sid"]]),
        )
        self.router.add("POST", r"/v1/sessions/(?P<sid>[^/]+)$", self._update_session)
        self.router.add(
            "GET",
            r"/v1/sessions/(?P<sid>[^/]+)$",
            lambda _request, match: httpx.Response(200, json=self.created[match["sid"]]),
        )

    def dispatch(self, request: httpx.Request) -> httpx.Response:
        self.requests.append(request)
        return self.router.dispatch(request)

    def _vault(self, request: httpx.Request, _match: object) -> httpx.Response:
        body: dict[str, Any] = json.loads(request.content) if request.content else {}
        vault = {
            "id": f"vlt_{len(self.requests)}",
            "type": "vault",
            "display_name": body.get("display_name", "v"),
            "metadata": body.get("metadata"),
            "archived_at": None,
            "created_at": "2026-10-10T00:00:00Z",
            "updated_at": "2026-10-10T00:00:00Z",
        }
        self.vaults[vault["id"]] = vault
        return httpx.Response(200, json=vault)

    def vault_named(self, prefix: str) -> list[str]:
        return [v["id"] for v in self.vaults.values() if v["display_name"].startswith(prefix)]

    def urls(self, vault_id: str) -> dict[str, str]:
        """Each credential's URL in `vault_id`, mapped to its token."""
        return {
            cred["auth"]["mcp_server_url"]: self.tokens[cred["id"]]
            for cred in self.credentials.get(vault_id, {}).values()
        }

    def _credential(self, request: httpx.Request, match: re.Match[str]) -> httpx.Response:
        body: dict[str, Any] = json.loads(request.content)
        slots = self.credentials.setdefault(match["vid"], {})
        auth = {k: v for k, v in body["auth"].items() if k not in {"token", "secret_value"}}
        if (credential_id := match.groupdict().get("cid")) is not None:
            cred = slots[credential_id]
            cred["auth"] = {**cred["auth"], **auth}
            cred["metadata"] = body.get("metadata", cred["metadata"])
        else:
            cred = {
                "id": f"cred_{len(self.requests)}",
                "type": "vault_credential",
                "vault_id": match["vid"],
                "auth": auth,
                "metadata": body.get("metadata", {}),
                "created_at": "2026-10-10T00:00:00Z",
                "updated_at": "2026-10-10T00:00:00Z",
            }
            slots[cred["id"]] = cred
        if "token" in body["auth"]:
            self.tokens[cred["id"]] = body["auth"]["token"]
        return httpx.Response(200, json=cred)

    def _update_session(self, request: httpx.Request, match: re.Match[str]) -> httpx.Response:
        body: dict[str, Any] = json.loads(request.content)
        created = self.created[match["sid"]]
        agent = created["agent"]
        assert isinstance(agent, dict)
        agent.update({k: v for k, v in body.get("agent", {}).items() if k != "type"})
        return httpx.Response(200, json=created)

    def _delete(self, _request: httpx.Request, match: re.Match[str]) -> httpx.Response:
        del self.credentials[match["vid"]][match["cid"]]
        return httpx.Response(200, json={"id": match["cid"], "type": "vault_credential_deleted"})

    def _session(self, request: httpx.Request, _match: object) -> httpx.Response:
        body: dict[str, Any] = json.loads(request.content)
        self.sessions += 1
        created: dict[str, object] = {
            "id": f"sess_{self.sessions}",
            "type": "session",
            "agent": {
                "id": body["agent"] if isinstance(body["agent"], str) else body["agent"]["id"],
                "mcp_servers": [],
                "model": {"id": "claude-sonnet-4-6"},
                "name": "daimon",
                "skills": [],
                "tools": [],
                "type": "agent",
                "version": 1,
            },
            "created_at": "2026-10-10T00:00:00Z",
            "outcome_evaluations": [],
            "environment_id": body["environment_id"],
            "metadata": body.get("metadata", {}),
            "resources": [
                {**resource, "id": f"res_{index}"}
                for index, resource in enumerate(body.get("resources", []))
            ],
            "stats": {},
            "status": "idle",
            "updated_at": "2026-10-10T00:00:00Z",
            "usage": {},
            "vault_ids": body.get("vault_ids", []),
        }
        self.created[str(created["id"])] = created
        return httpx.Response(200, json=created)


def _deps(sessionmaker: async_sessionmaker[AsyncSession], fake: _Fake) -> TurnDeps:
    return plain_turn_deps(build_fake_anthropic(fake.dispatch), sessionmaker, channel_backends=True)


async def _app_agent(
    session: AsyncSession, tenant: TenantRow
) -> tuple[BetaManagedAgentsAgent, BetaEnvironment]:
    agent = ma_agent(id="ag_1", tenant_id=tenant.id)
    return agent, ma_environment(id="env_1", tenant_id=tenant.id)


def _admission(
    account_id: uuid.UUID,
    agent: BetaManagedAgentsAgent,
    env: BetaEnvironment,
    revision: ConfigRevision | None,
    *,
    ever_shared: bool = False,
) -> Admission:
    return Admission(
        account_id=account_id,
        agent=agent,
        environment=env,
        config=ResolvedConfig(agent_name="daimon", environment_name="default"),
        origin_channel_id="chan-1",
        backend_revision=revision,
        backend_revision_origin="channel" if revision is not None else None,
        backend_ever_shared=ever_shared
        or (revision is not None and revision.thread_mode == "shared"),
    )


async def _bind(
    deps: TurnDeps,
    tenant: TenantRow,
    admission: Admission,
    *,
    user: str,
    thread_id: str = "thread-1",
) -> PreparedTurn:
    return await bind_session(
        deps,
        admission,
        tenant_id=tenant.id,
        platform="discord",
        external_user_id=user,
        thread_id=thread_id,
        session_account_id=admission.account_id,
        reuse_existing=True,
    )


def _slot(tenant: TenantRow, thread_id: str = "thread-1"):
    return shared_slot(tenant.id, "discord", "chan-1", thread_id)


# Pure rules


def test_the_shared_owner_is_a_pure_function_of_the_thread_and_never_a_legacy_key() -> None:
    tenant_a, tenant_b = uuid.uuid4(), uuid.uuid4()
    owner = shared_owner(shared_slot(tenant_a, "discord", "chan-1", "thread-1"))
    assert owner == shared_owner(shared_slot(tenant_a, "discord", "chan-1", "thread-1"))
    # Cross-tenant: the same platform ids in another tenant are another thread.
    assert owner != shared_owner(shared_slot(tenant_b, "discord", "chan-1", "thread-1"))
    assert owner != shared_owner(shared_slot(tenant_a, "discord", "chan-1", "thread-2"))
    legacy = uuid.uuid5(uuid.NAMESPACE_URL, f"legacy-thread-sentinel:{tenant_a}:thread-1")
    assert owner != legacy


def test_only_a_revision_that_can_share_makes_a_thread_read_its_binding() -> None:
    channel = channel_ref(uuid.uuid4(), "discord", "chan-1")
    from mux.contracts.config import resolve_default

    per_caller_once = ConfigRevision.create(channel, 1, resolve_default(None))
    per_caller_changed = ConfigRevision.create(channel, 2, resolve_default(None))
    shared = ConfigRevision.create(channel, 1, resolve_default(_SHARED))
    assert may_have_shared_binding(None, ever_shared=False) is False
    assert may_have_shared_binding(per_caller_once, ever_shared=False) is False
    # Changed but never shared: still nothing to read.
    assert may_have_shared_binding(per_caller_changed, ever_shared=False) is False
    assert may_have_shared_binding(per_caller_changed, ever_shared=True) is True
    assert may_have_shared_binding(shared, ever_shared=True) is True


async def test_recent_shared_thread_count_reads_each_provider_store(
    db_session: AsyncSession,
) -> None:
    tenant = await make_tenant(db_session)
    now = datetime.now(UTC)
    for index, (provider, profile, native_agent, origin) in enumerate(
        (
            (MANAGED_AGENTS.provider, MANAGED_AGENTS.profile_id, "ag_1", "channel"),
            (
                PERSISTENT_WORKSPACE.provider,
                PERSISTENT_WORKSPACE.profile_id,
                "native-openai",
                "agent",
            ),
            (INLINE_REUSE.provider, INLINE_REUSE.profile_id, "native-gemini", "agent"),
            (LOOP.provider, LOOP.profile_id, "sh_agent_setup", "channel"),
            (PERSISTENT_WORKSPACE.provider, PERSISTENT_WORKSPACE.profile_id, "ag_1", "channel"),
        )
    ):
        slot = shared_slot(tenant.id, "discord", f"room-{index}", f"thread-{index}")
        binding_id = str(shared_owner(slot))
        session_id = f"shared-{index}"
        model = FLASH_PRIMARY if provider == INLINE_REUSE.provider else "gpt-6-luna"
        if origin == "agent":
            retained = await record_born_backend(
                db_session,
                tenant_id=tenant.id,
                record_id="ag_1",
                agent_name="Example",
                provider=provider,
                model=model,
                follow=True,
            )
            revision = ConfigRevision.create(
                slot.thread.channel,
                1,
                resolve_default(
                    BackendConfig(
                        backend=provider,
                        profile=profile,
                        model=model,
                        thread_mode="shared",
                    )
                ),
            )
            await mux_state.put_agent_config_revision(db_session, revision, retained=retained)
        elif provider != MANAGED_AGENTS.provider:
            await set_channel_backend(
                db_session,
                slot.thread.channel,
                BackendConfig(
                    backend=provider, profile=profile, model="gpt-6-luna", thread_mode="shared"
                ),
            )
        refs = {"session": session_id, "agent": native_agent}
        if provider == LOOP.provider:
            refs["answers"] = "ag_1"
        await mux_state.put_binding(
            db_session,
            ProviderBinding(
                id=binding_id,
                thread=slot.thread,
                provider=provider,
                profile=profile,
                native_refs=refs,
                generation=1,
                config_revision=1,
            ),
            expected_generation=0,
        )
        if provider == MANAGED_AGENTS.provider:
            await new_thread_session(
                db_session,
                tenant_id=tenant.id,
                thread_id=slot.thread.thread_id,
                ma_session_id=session_id,
                ma_agent_id="ag_1",
                channel_id=slot.thread.channel.channel_id,
                account_id=shared_owner(slot),
            )
        else:
            await db_session.execute(
                text("""
                    UPDATE journal_session SET last_appended_at = :at
                    WHERE session_id = :session
                """),
                {
                    "session": session_id,
                    "at": now,
                },
            )
    assert (
        await count_recent_shared_threads(
            db_session, tenant_id=tenant.id, agent_id="ag_1", since=now - timedelta(days=30)
        )
        == 5
    )
    assert (
        await count_recent_shared_threads(
            db_session, tenant_id=tenant.id, agent_id="another", since=now - timedelta(days=30)
        )
        == 0
    )
    assert (
        await count_recent_shared_threads(
            db_session, tenant_id=tenant.id, agent_id="ag_1", since=now + timedelta(days=1)
        )
        == 0
    )


# C01


async def test_space_agent_uses_shared_slot_only_when_it_is_room_agent(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    agent, env = await _app_agent(db_session, tenant)
    revision = await set_channel_backend(
        db_session, channel_ref(tenant.id, "discord", "chan-1"), _SHARED
    )
    await db_session.commit()
    deps = replace(
        _deps(db_session_factory, _Fake()),
        deployment_default=DeploymentDefault(agent_name="daimon"),
    )
    admission = _admission(account.id, agent, env, revision)
    same = replace(
        admission,
        config=admission.config.model_copy(
            update={"agent_name_tier": "space", "answer_source": "space"}
        ),
    )
    different = replace(
        same,
        config=same.config.model_copy(update={"agent_name": "agent-b"}),
    )
    assert (
        await _shared_thread(
            deps, same, tenant_id=tenant.id, platform="discord", thread_id="thread-1"
        )
        is not None
    )
    assert (
        await _shared_thread(
            deps, different, tenant_id=tenant.id, platform="discord", thread_id="thread-1"
        )
        is None
    )
    explicit = replace(
        different,
        config=different.config.model_copy(update={"answer_source": "explicit"}),
    )
    assert (
        await _shared_thread(
            deps, explicit, tenant_id=tenant.id, platform="discord", thread_id="thread-1"
        )
        is not None
    )


@pytest.mark.parametrize("outside_first", [False, True])
async def test_two_agents_in_one_shared_thread_keep_separate_sessions(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    outside_first: bool,
) -> None:
    tenant = await make_tenant(db_session)
    inside = await make_account(db_session, tenant=tenant)
    outside = await make_account(db_session, tenant=tenant)
    room_agent, env = await _app_agent(db_session, tenant)
    other_agent = ma_agent(id="ag_2", name="agent-b", tenant_id=tenant.id)
    revision = await set_channel_backend(
        db_session, channel_ref(tenant.id, "discord", "chan-1"), _SHARED
    )
    await db_session.commit()
    deps = replace(
        _deps(db_session_factory, _Fake()),
        deployment_default=DeploymentDefault(agent_name="daimon"),
    )
    room_turn = _admission(inside.id, room_agent, env, revision)
    outside_turn = replace(
        _admission(outside.id, other_agent, env, revision),
        config=ResolvedConfig(
            agent_name="agent-b",
            agent_name_tier="space",
            answer_source="space",
            environment_name="default",
        ),
    )
    turns = (
        [(outside_turn, "outside"), (room_turn, "inside")]
        if outside_first
        else [(room_turn, "inside"), (outside_turn, "outside")]
    )
    prepared = {name: await _bind(deps, tenant, admission, user=name) for admission, name in turns}
    assert prepared["inside"].ma_session_id != prepared["outside"].ma_session_id
    assert prepared["inside"].session_account_id == (
        inside.id if outside_first else shared_owner(_slot(tenant))
    )
    assert prepared["outside"].session_account_id == outside.id
    assert prepared["inside"].admission.agent.id == room_agent.id
    assert prepared["outside"].admission.agent.id == other_agent.id


async def test_c01_two_callers_share_one_workspace_with_their_own_attribution(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    tenant = await make_tenant(db_session)
    alice = await make_account(db_session, tenant=tenant)
    bob = await make_account(db_session, tenant=tenant)
    agent, env = await _app_agent(db_session, tenant)
    revision = await set_channel_backend(
        db_session, channel_ref(tenant.id, "discord", "chan-1"), _SHARED
    )
    await db_session.commit()
    fake = _Fake()
    deps = _deps(db_session_factory, fake)

    first = await _bind(deps, tenant, _admission(alice.id, agent, env, revision), user="alice")
    second = await _bind(deps, tenant, _admission(bob.id, agent, env, revision), user="bob")

    assert fake.sessions == 1 and first.ma_session_id == second.ma_session_id
    assert second.reused is True
    owner = shared_owner(_slot(tenant))
    assert first.session_account_id == second.session_account_id == owner
    # Attribution stays with each caller: the outcome row and the recorder.
    assert (first.admission.account_id, second.admission.account_id) == (alice.id, bob.id)
    # No caller's identity entered the shared workspace.
    sent = b"".join(request.content for request in fake.requests)
    assert str(alice.id).encode() not in sent and str(bob.id).encode() not in sent
    async with db_session_factory() as s:
        binding = await mux_state.get_binding(s, _slot(tenant))
        for account in (alice.id, bob.id):
            assert (
                await get_live_thread_session(
                    s,
                    tenant_id=tenant.id,
                    platform="discord",
                    thread_id="thread-1",
                    account_id=account,
                )
                is None
            )
    assert binding is not None
    assert binding.native_refs["session"] == first.ma_session_id
    assert (binding.legacy_account_id, binding.config_revision) == (None, revision.local)


async def test_c01_each_writer_is_charged_for_their_own_turns_in_a_shared_session(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    """Shared session, separate charges: every usage row names the person whose
    turn spent it, and every debit is that turn's own ledger row."""
    tenant = await make_tenant(db_session)
    alice = await make_account(db_session, tenant=tenant)
    bob = await make_account(db_session, tenant=tenant)
    agent, env = await _app_agent(db_session, tenant)
    revision = await set_channel_backend(
        db_session, channel_ref(tenant.id, "discord", "chan-1"), _SHARED
    )
    await db_session.commit()
    deps = _deps(db_session_factory, _Fake())
    alices = await _bind(deps, tenant, _admission(alice.id, agent, env, revision), user="alice")
    bobs = await _bind(deps, tenant, _admission(bob.id, agent, env, revision), user="bob")
    assert alices.ma_session_id == bobs.ma_session_id

    spent = {"alice": (10, 20), "bob": (300, 400)}
    for prepared, user in ((alices, "alice"), (bobs, "bob")):
        tokens_in, tokens_out = spent[user]
        await prepared._record(  # pyright: ignore[reportPrivateUsage]
            event=BetaManagedAgentsSpanModelRequestEndEvent(
                id=f"evt_{user}",
                is_error=False,
                model_request_start_id=f"start_{user}",
                model_usage=ma_model_usage(input_tokens=tokens_in, output_tokens=tokens_out),
                processed_at=datetime.now(UTC),
                type="span.model_request_end",
            )
        )
    # A replayed event is not charged twice.
    await alices._record(  # pyright: ignore[reportPrivateUsage]
        event=BetaManagedAgentsSpanModelRequestEndEvent(
            id="evt_alice",
            is_error=False,
            model_request_start_id="start_alice",
            model_usage=ma_model_usage(input_tokens=10, output_tokens=20),
            processed_at=datetime.now(UTC),
            type="span.model_request_end",
        )
    )

    async with db_session_factory() as s:
        events = await usage_events.list_for_tenant(s, tenant_id=tenant.id)
        ledger = await tenant_ledger.list_for_tenant(s, tenant_id=tenant.id)
        per_user = {
            user: await usage_events.list_for_tenant(s, tenant_id=tenant.id, platform_user_id=user)
            for user in spent
        }
    shared_session = alices.ma_session_id
    assert {(e.platform_user_id, e.input_tokens, e.output_tokens) for e in events} == {
        ("alice", 10, 20),
        ("bob", 300, 400),
    }
    assert {e.managed_session_id for e in events} == {shared_session}
    assert [len(per_user["alice"]), len(per_user["bob"])] == [1, 1]
    debits = sorted(row.idempotency_key for row in ledger if row.delta_usd < 0)
    assert debits == [f"turn:{shared_session}:evt_alice", f"turn:{shared_session}:evt_bob"]
    by_key = {row.idempotency_key: row.delta_usd for row in ledger}
    # Bob spent more, so his debit is the larger one: each writer's own cost.
    assert by_key[f"turn:{shared_session}:evt_bob"] < by_key[f"turn:{shared_session}:evt_alice"]


# Legacy history


async def test_legacy_private_history_is_never_the_shared_session(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    tenant = await make_tenant(db_session)
    alice = await make_account(db_session, tenant=tenant)
    bob = await make_account(db_session, tenant=tenant)
    agent, env = await _app_agent(db_session, tenant)
    await new_thread_session(
        db_session,
        tenant_id=tenant.id,
        thread_id="thread-1",
        account_id=alice.id,
        ma_session_id="sess_private",
    )
    legacy_sentinel = uuid.uuid5(uuid.NAMESPACE_URL, f"legacy-thread-sentinel:{tenant.id}:thread-1")
    await new_thread_session(
        db_session,
        tenant_id=tenant.id,
        thread_id="thread-1",
        account_id=legacy_sentinel,
        ma_session_id="sess_legacy_shared",
    )
    revision = await set_channel_backend(
        db_session, channel_ref(tenant.id, "discord", "chan-1"), _SHARED
    )
    await db_session.commit()
    fake = _Fake()
    deps = _deps(db_session_factory, fake)

    # A thread with history is not new: it stays per caller, and bob gets his own.
    bobs = await _bind(deps, tenant, _admission(bob.id, agent, env, revision), user="bob")
    # A new thread in the same channel shares, under an owner no legacy row has.
    fresh = await _bind(
        deps, tenant, _admission(alice.id, agent, env, revision), user="alice", thread_id="thread-2"
    )

    assert bobs.session_account_id == bob.id
    assert bobs.ma_session_id not in ("sess_private", "sess_legacy_shared")
    assert fresh.session_account_id == shared_owner(_slot(tenant, "thread-2"))
    assert fresh.ma_session_id not in ("sess_private", "sess_legacy_shared")
    async with db_session_factory() as s:
        for thread_id in ("thread-1", "thread-2"):
            owner = shared_owner(_slot(tenant, thread_id))
            row = await get_live_thread_session(
                s, tenant_id=tenant.id, platform="discord", thread_id="thread-1", account_id=owner
            )
            assert row is None
        private = await get_live_thread_session(
            s, tenant_id=tenant.id, platform="discord", thread_id="thread-1", account_id=alice.id
        )
    assert private is not None and private.ma_session_id == "sess_private"


# C14


async def test_c14_a_thread_stays_on_the_revision_it_was_bound_under(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    tenant = await make_tenant(db_session)
    alice = await make_account(db_session, tenant=tenant)
    agent, env = await _app_agent(db_session, tenant)
    channel = channel_ref(tenant.id, "discord", "chan-1")
    shared = await set_channel_backend(db_session, channel, _SHARED)
    await db_session.commit()
    fake = _Fake()
    deps = _deps(db_session_factory, fake)
    t1 = await _bind(deps, tenant, _admission(alice.id, agent, env, shared), user="alice")

    per_caller = await set_channel_backend(db_session, channel, BackendConfig())
    await db_session.commit()
    again = await _bind(
        deps, tenant, _admission(alice.id, agent, env, per_caller, ever_shared=True), user="alice"
    )
    t2 = await _bind(
        deps,
        tenant,
        _admission(alice.id, agent, env, per_caller, ever_shared=True),
        user="alice",
        thread_id="thread-2",
    )

    assert again.ma_session_id == t1.ma_session_id
    assert again.session_account_id == shared_owner(_slot(tenant))
    assert t2.session_account_id == alice.id

    # A thread pinned to a revision that can no longer run fails visibly.
    unrunnable = await set_channel_backend(
        db_session,
        channel,
        BackendConfig(
            backend="openai",
            profile="openai.persistent_workspace",
            model="gpt-5",
            thread_mode="shared",
        ),
    )
    slot3 = _slot(tenant, "thread-3")
    await record_shared_binding(
        db_session,
        SharedThread(slot=slot3, owner=shared_owner(slot3), revision=unrunnable, binding=None),
        ma_session_id="sess_openai",
    )
    await db_session.commit()
    before = len(fake.requests)
    with pytest.raises(AdmissionDenied) as raised:
        await _bind(
            deps,
            tenant,
            _admission(alice.id, agent, env, per_caller, ever_shared=True),
            user="alice",
            thread_id="thread-3",
        )
    assert raised.value.reason == "backend_unsupported"
    assert len(fake.requests) == before


# Cross-tenant


async def test_another_tenants_thread_with_the_same_ids_is_another_binding(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    fake = _Fake()
    deps = _deps(db_session_factory, fake)
    prepared: list[PreparedTurn] = []
    tenants: list[TenantRow] = []
    for _ in range(2):
        tenant = await make_tenant(db_session)
        account = await make_account(db_session, tenant=tenant)
        agent, env = await _app_agent(db_session, tenant)
        revision = await set_channel_backend(
            db_session, channel_ref(tenant.id, "discord", "chan-1"), _SHARED
        )
        await db_session.commit()
        prepared.append(
            await _bind(deps, tenant, _admission(account.id, agent, env, revision), user="u")
        )
        tenants.append(tenant)

    assert prepared[0].ma_session_id != prepared[1].ma_session_id
    assert prepared[0].session_account_id != prepared[1].session_account_id
    async with db_session_factory() as s:
        a = await mux_state.get_binding(s, _slot(tenants[0]))
        b = await mux_state.get_binding(s, _slot(tenants[1]))
    assert a is not None and b is not None and a.id != b.id
    assert a.thread.channel.tenant_id == str(tenants[0].id)


# Per caller stays byte-identical, with no extra reads


_WRITE_VERBS = ("INSERT", "UPDATE", "DELETE")


async def test_unconfigured_and_per_caller_binds_read_nothing_new(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    tenant = await make_tenant(db_session)
    alice = await make_account(db_session, tenant=tenant)
    agent, env = await _app_agent(db_session, tenant)
    per_caller = await set_channel_backend(
        db_session, channel_ref(tenant.id, "discord", "chan-1"), BackendConfig()
    )
    # Configured again, still never shared: revision 2 reads no binding either.
    reconfigured = await set_channel_backend(
        db_session,
        channel_ref(tenant.id, "discord", "chan-1"),
        BackendConfig(requires={"artifacts": CapabilityRequirement(level="required")}),
    )
    assert reconfigured.local == 2
    await db_session.commit()
    statements: list[str] = []

    def capture(_conn: object, _cursor: object, statement: str, *_rest: object) -> None:
        statements.append(statement)

    bind = db_session.bind
    assert isinstance(bind, AsyncConnection)
    engine = bind.sync_engine
    event.listen(engine, "before_cursor_execute", capture)
    try:
        traces: list[list[str]] = []
        fake = _Fake()
        # Warm the agent's memory store, provisioned on its first session only.
        await _bind(
            _deps(db_session_factory, fake),
            tenant,
            _admission(alice.id, agent, env, None),
            user="alice",
            thread_id="t-warm",
        )
        for index, revision in enumerate((None, per_caller, reconfigured)):
            statements.clear()
            prepared = await _bind(
                _deps(db_session_factory, fake),
                tenant,
                _admission(alice.id, agent, env, revision),
                user="alice",
                thread_id=f"t-{index}",
            )
            assert prepared.session_account_id == alice.id
            traces.append(list(statements))
    finally:
        event.remove(engine, "before_cursor_execute", capture)

    assert traces[0] == traces[1] == traces[2]
    touched = " ".join(traces[1] + traces[2])
    writes = " ".join(
        s for s in traces[1] + traces[2] if s.lstrip().upper().startswith(_WRITE_VERBS)
    )
    # The mux path publishes every non-DM first bind to the neutral binding
    # tables (`turn/prepare.py` `prepared_persistence`), shared or not, so
    # those are written there and only there. Both paths read the thread's
    # binding slot first, to carry over a conversation from a provider the
    # thread was moved off (`turn/carry_over.py` `thread_predecessor`). The
    # traces above are identical for the unconfigured, per-caller and
    # reconfigured channels either way.
    published = ("provider_binding", "journal_session")
    on_mux = load_turn_settings().path == "mux"
    for table in published:
        assert (table in writes) == on_mux, f"{table} is written on the mux path only"
    assert "channel_config_revision" not in touched, "no channel revision is read"


# SYS-047 / SYS-048 still decide first


@pytest.mark.parametrize(
    ("policy", "reason"),
    [
        (TenantAccessPolicy(invoker_user_ids=("staff-1",)), "invoker_not_allowed"),
        (TenantAccessPolicy(channel_rules={"chan-1": ChannelRule(writers="none")}), "writers_none"),
    ],
)
async def test_access_policy_and_protection_refuse_before_a_shared_thread_is_considered(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
    policy: TenantAccessPolicy,
    reason: str,
) -> None:
    tenant = await make_tenant(db_session)
    await make_tenant_config(
        db_session, tenant=tenant, agent_name="daimon", environment_name="default"
    )
    await make_ledger_entry(db_session, tenant=tenant, delta_usd=Decimal("10"))
    await set_channel_backend(db_session, channel_ref(tenant.id, "discord", "chan-1"), _SHARED)
    await set_access_policy(db_session, tenant_id=tenant.id, policy=policy)
    await db_session.commit()
    calls: list[httpx.Request] = []
    router = resolved_agent_env_router(
        ma_agent(id="ag_1", name="daimon", tenant_id=tenant.id),
        ma_environment(id="env_1", name="default", tenant_id=tenant.id),
    )
    deps = replace(
        _deps(db_session_factory, _Fake()),
        anthropic=build_fake_anthropic(
            lambda request: (calls.append(request), router.dispatch(request))[1]
        ),
    )

    with pytest.raises(AdmissionDenied) as raised:
        await admit_chat(deps, tenant, now=_NOW)
    assert raised.value.reason == reason
    assert calls == []


# M1: the owner key is injective (Teams ids contain ':')


def test_the_owner_key_cannot_collide_on_separators() -> None:
    tenant = uuid.uuid4()
    assert shared_owner(shared_slot(tenant, "teams", "19:a", "b")) != shared_owner(
        shared_slot(tenant, "teams", "19", "a:b")
    )


# B1: two first turns in a new shared thread


@pytest.fixture
async def engine_factory(
    db_engine: AsyncEngine, db_clean: None
) -> async_sessionmaker[AsyncSession]:
    """Pooled connections of their own, so concurrent binds really race."""
    return async_sessionmaker(db_engine, expire_on_commit=False)


async def test_concurrent_records_of_one_session_return_one_binding(
    engine_factory: async_sessionmaker[AsyncSession], monkeypatch: pytest.MonkeyPatch
) -> None:
    async with engine_factory() as session, session.begin():
        tenant = await make_tenant(session)
        revision = await set_channel_backend(
            session, channel_ref(tenant.id, "discord", "chan-1"), _SHARED
        )
    slot = _slot(tenant)
    shared = SharedThread(slot=slot, owner=shared_owner(slot), revision=revision, binding=None)

    async def record(session_id: str) -> ProviderBinding:
        async with engine_factory() as session, session.begin():
            return await record_shared_binding(session, shared, ma_session_id=session_id)

    first, second = await asyncio.gather(record("sess_x"), record("sess_x"))
    assert first == second and first.generation == 1

    # A writer that read the slot empty and lost to another session must not
    # take it over: the conflict stands.
    real_get = mux_state.get_binding
    reads = 0

    async def stale_first_read(session: AsyncSession, slot_: object) -> ProviderBinding | None:
        nonlocal reads
        reads += 1
        return None if reads == 1 else await real_get(session, slot_)  # type: ignore[arg-type]

    monkeypatch.setattr(mux_state, "get_binding", stale_first_read)
    with pytest.raises(BindingConflict):
        await record("sess_y")


async def test_c13_two_first_turns_in_a_new_shared_thread_share_one_session(
    engine_factory: async_sessionmaker[AsyncSession],
) -> None:
    async with engine_factory() as session, session.begin():
        tenant = await make_tenant(session)
        alice = await make_account(session, tenant=tenant)
        bob = await make_account(session, tenant=tenant)
        agent, env = await _app_agent(session, tenant)
        revision = await set_channel_backend(
            session, channel_ref(tenant.id, "discord", "chan-1"), _SHARED
        )
    fake = _Fake()
    deps = _deps(engine_factory, fake)

    first, second = await asyncio.gather(
        _bind(deps, tenant, _admission(alice.id, agent, env, revision), user="alice"),
        _bind(deps, tenant, _admission(bob.id, agent, env, revision), user="bob"),
    )

    assert first.ma_session_id == second.ma_session_id
    assert fake.sessions == 1
    async with engine_factory() as session:
        binding = await mux_state.get_binding(session, _slot(tenant))
    assert binding is not None and binding.generation == 1
    assert binding.native_refs["session"] == first.ma_session_id


# C15 / C16 on Daimon's Anthropic port


async def test_c15_migrate_is_unsupported_and_leaves_the_binding_unchanged(
    db_session: AsyncSession,
) -> None:
    tenant = await make_tenant(db_session)
    revision = await set_channel_backend(
        db_session, channel_ref(tenant.id, "discord", "chan-1"), _SHARED
    )
    slot = _slot(tenant)
    bound = await record_shared_binding(
        db_session,
        SharedThread(slot=slot, owner=shared_owner(slot), revision=revision, binding=None),
        ma_session_id="sess_1",
    )
    backend = managed_agents(build_fake_anthropic(_Fake().dispatch))
    scope = Scope(tenant_id=str(tenant.id), account_id="a", principal_id="p", authorization_id="z")
    ref = ResourceRef(
        id="sess_1",
        kind="session",
        provider="anthropic",
        account_scope_id=backend.account_scope_id,
        tenant_id=str(tenant.id),
    )
    target = await set_channel_backend(
        db_session,
        channel_ref(tenant.id, "discord", "chan-1"),
        BackendConfig(backend="openai", profile="openai.persistent_workspace", model="gpt-5"),
    )

    with pytest.raises(MigrationUnsupported):
        await backend.sessions.migrate(scope, ref, target, expected=bound.generation, key="k")

    assert await mux_state.get_binding(db_session, slot) == bound


def test_c16_the_port_exposes_no_raw_client_and_refuses_undeclared_extensions() -> None:
    client = build_fake_anthropic(_Fake().dispatch)
    backend = managed_agents(client)
    raw_names = {"client", "raw_client", "sdk", "raw", "anthropic"}
    for port in (backend, backend.sessions, backend.events):
        public = {name for name in dir(port) if not name.startswith("_")}
        assert not public & raw_names
        for name in public:
            # Static lookup: a property such as `models` may itself refuse.
            value = inspect.getattr_static(port, name)
            assert not isinstance(value, (AsyncAnthropic, httpx.AsyncClient))
    with pytest.raises(UnsupportedCapability):
        backend.extension(object, namespace="anthropic.undeclared", version=1)
    offered = backend.capabilities().extensions[0]
    with pytest.raises(ExtensionVersionError):
        backend.extension(object, namespace=offered.namespace, version=offered.version + 99)


# Review round 2: new threads only, no personal servers, sharing history in one read


async def test_an_existing_thread_stays_per_caller_when_the_channel_starts_sharing(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    tenant = await make_tenant(db_session)
    alice = await make_account(db_session, tenant=tenant)
    bob = await make_account(db_session, tenant=tenant)
    agent, env = await _app_agent(db_session, tenant)
    channel = channel_ref(tenant.id, "discord", "chan-1")
    per_caller = await set_channel_backend(db_session, channel, BackendConfig())
    await db_session.commit()
    fake = _Fake()
    deps = _deps(db_session_factory, fake)
    private = await _bind(deps, tenant, _admission(alice.id, agent, env, per_caller), user="alice")

    shared = await set_channel_backend(db_session, channel, _SHARED)
    await db_session.commit()
    again = await _bind(deps, tenant, _admission(alice.id, agent, env, shared), user="alice")
    bobs = await _bind(deps, tenant, _admission(bob.id, agent, env, shared), user="bob")
    new_thread = await _bind(
        deps, tenant, _admission(alice.id, agent, env, shared), user="alice", thread_id="thread-2"
    )

    assert again.ma_session_id == private.ma_session_id
    assert again.session_account_id == alice.id
    assert bobs.session_account_id == bob.id and bobs.ma_session_id != private.ma_session_id
    assert new_thread.session_account_id == shared_owner(_slot(tenant, "thread-2"))
    async with db_session_factory() as s:
        assert await mux_state.get_binding(s, _slot(tenant)) is None


async def test_the_sharing_history_comes_with_the_revision(db_session: AsyncSession) -> None:
    tenant = await make_tenant(db_session)
    channel = channel_ref(tenant.id, "discord", "chan-1")
    assert await current_backend_and_sharing(db_session, channel) == (None, False)
    first = await set_channel_backend(db_session, channel, BackendConfig())
    assert await current_backend_and_sharing(db_session, channel) == (first, False)
    await set_channel_backend(db_session, channel, _SHARED)
    back = await set_channel_backend(db_session, channel, BackendConfig())
    assert await current_backend_and_sharing(db_session, channel) == (back, True)


async def test_a_shared_session_carries_no_personally_connected_server(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    tenant = await make_tenant(db_session)
    alice = await make_account(db_session, tenant=tenant)
    agent_uuid = derive_agent_uuid(tenant_id=tenant.id, ma_agent_id="ag_personal")
    await _record_personal_sign_in(
        db_session, tenant_id=tenant.id, account_id=alice.id, agent_uuid=agent_uuid
    )
    toolset: dict[str, object] = {
        "type": "mcp_toolset",
        "configs": [],
        "default_config": {"enabled": True, "permission_policy": {"type": "always_allow"}},
    }
    agent = ma_agent(
        id="ag_personal",
        tenant_id=tenant.id,
        mcp_servers=[
            {"name": "docs", "type": "url", "url": "https://mcp.example.com/docs"},
            {"name": "team", "type": "url", "url": "https://mcp.example.com/team"},
        ],
        tools=[{**toolset, "mcp_server_name": "docs"}, {**toolset, "mcp_server_name": "team"}],
    )
    env = ma_environment(id="env_1", tenant_id=tenant.id)
    revision = await set_channel_backend(
        db_session, channel_ref(tenant.id, "discord", "chan-1"), _SHARED
    )
    await db_session.commit()
    fake = _Fake()

    # Alice herself connected `docs`; her turn in the shared thread still leaves it off.
    await _bind(
        _deps(db_session_factory, fake),
        tenant,
        _admission(alice.id, agent, env, revision),
        user="alice",
    )

    (create,) = [r for r in fake.requests if r.method == "POST" and r.url.path == "/v1/sessions"]
    sent = json.loads(create.content)["agent"]
    assert sent["type"] == "agent_with_overrides"
    assert [server["name"] for server in sent["mcp_servers"]] == ["team"]
    assert [tool["mcp_server_name"] for tool in sent["tools"]] == ["team"]
    assert b"mcp.example.com/docs" not in create.content


_TEAM = "https://mcp.example.com/team"
_DOCS = "https://mcp.example.com/docs"


def _token_agent(tenant: TenantRow) -> BetaManagedAgentsAgent:
    """`docs` is somebody's personal OAuth server; `team` takes the agent's token."""
    toolset: dict[str, object] = {
        "type": "mcp_toolset",
        "configs": [],
        "default_config": {"enabled": True, "permission_policy": {"type": "always_allow"}},
    }
    return ma_agent(
        id="ag_personal",
        tenant_id=tenant.id,
        mcp_servers=[
            {"name": "docs", "type": "url", "url": _DOCS},
            {"name": "team", "type": "url", "url": _TEAM},
        ],
        tools=[{**toolset, "mcp_server_name": "docs"}, {**toolset, "mcp_server_name": "team"}],
    )


def _vault_deps(sessionmaker: async_sessionmaker[AsyncSession], fake: _Fake) -> TurnDeps:
    from cryptography.fernet import Fernet, MultiFernet
    from pydantic import SecretStr

    return replace(
        _deps(sessionmaker, fake),
        fernet=MultiFernet([Fernet(Fernet.generate_key())]),
        mcp=McpSettings(public_url="https://daimon.example/mcp", jwt_secret=SecretStr("s" * 32)),
    )


def _seed_vault(fake: _Fake, display_name: str, *creds: tuple[str, str, str]) -> str:
    """Put a vault holding `(auth type, url, token)` credentials on the fake."""
    vault_id = f"vlt_seed_{len(fake.vaults)}"
    fake.vaults[vault_id] = {
        "id": vault_id,
        "type": "vault",
        "display_name": display_name,
        "metadata": None,
        "archived_at": None,
        "created_at": "2026-10-01T00:00:00Z",
        "updated_at": "2026-10-01T00:00:00Z",
    }
    for index, (kind, url, token) in enumerate(creds):
        cred_id = f"cred_seed_{vault_id}_{index}"
        auth: dict[str, Any] = {"type": kind, "mcp_server_url": url}
        if kind == "mcp_oauth":
            auth["expires_at"] = None
        fake.credentials.setdefault(vault_id, {})[cred_id] = {
            "id": cred_id,
            "type": "vault_credential",
            "vault_id": vault_id,
            "auth": auth,
            "metadata": {},
            "created_at": "2026-10-01T00:00:00Z",
            "updated_at": "2026-10-01T00:00:00Z",
        }
        fake.tokens[cred_id] = token
    return vault_id


async def test_a_shared_session_authenticates_agent_wide_servers_only(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    from daimon.testing.server_keys import save_agent_mcp_credential

    tenant = await make_tenant(db_session)
    alice = await make_account(db_session, tenant=tenant)
    agent = _token_agent(tenant)
    agent_uuid = derive_agent_uuid(tenant_id=tenant.id, ma_agent_id=agent.id)
    await _record_personal_sign_in(
        db_session, tenant_id=tenant.id, account_id=alice.id, agent_uuid=agent_uuid
    )
    revision = await set_channel_backend(
        db_session, channel_ref(tenant.id, "discord", "chan-1"), _SHARED
    )
    await db_session.commit()
    fake = _Fake()
    deps = _vault_deps(db_session_factory, fake)
    assert deps.fernet is not None
    await save_agent_mcp_credential(
        sessionmaker=db_session_factory,
        fernet=deps.fernet,
        tenant_id=tenant.id,
        agent_id=agent_uuid,
        mcp_server_url=_TEAM,
        plaintext_token="team-agent-token",
    )
    # Alice's own vault: her OAuth grant for `docs` and a token she pasted for `team`.
    personal = _seed_vault(
        fake,
        f"daimon-mcp:{alice.id}:{agent_uuid}",
        ("mcp_oauth", _DOCS, "alice-oauth"),
        ("static_bearer", _TEAM, "alice-pasted"),
    )
    owner = shared_owner(_slot(tenant))
    # A stray grant in the thread's vault is pruned: it holds the agent's tokens only.
    stray = _seed_vault(
        fake, f"daimon-shared:{owner}:{agent_uuid}", ("mcp_oauth", _DOCS, "alice-oauth")
    )

    prepared = await _bind(
        deps,
        tenant,
        _admission(alice.id, agent, ma_environment(id="env_1"), revision),
        user="alice",
    )

    assert fake.created[prepared.ma_session_id]["vault_ids"] == [stray]
    assert fake.urls(stray) == {_TEAM: "team-agent-token"}
    assert fake.urls(personal) == {_DOCS: "alice-oauth", _TEAM: "alice-pasted"}
    # No daimon-mcp vault and no JWT for the synthetic owner, nor anything of Alice's.
    assert fake.vault_named("daimon-mcp:") == [personal]
    assert not any(personal in r.url.path for r in fake.requests)
    assert not any(str(alice.id).encode() in (r.content or b"") for r in fake.requests)
    (create,) = [r for r in fake.requests if r.method == "POST" and r.url.path == "/v1/sessions"]
    sent = json.loads(create.content)["agent"]
    assert [server["name"] for server in sent["mcp_servers"]] == ["team"]


async def test_a_reused_shared_session_follows_agent_token_changes(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    from daimon.core.stores import agent_mcp_credentials as cred_store
    from daimon.testing.server_keys import save_agent_mcp_credential

    tenant = await make_tenant(db_session)
    alice = await make_account(db_session, tenant=tenant)
    bob = await make_account(db_session, tenant=tenant)
    agent = _token_agent(tenant)
    agent_uuid = derive_agent_uuid(tenant_id=tenant.id, ma_agent_id=agent.id)
    revision = await set_channel_backend(
        db_session, channel_ref(tenant.id, "discord", "chan-1"), _SHARED
    )
    await db_session.commit()
    fake = _Fake()
    deps = _vault_deps(db_session_factory, fake)
    assert deps.fernet is not None
    env = ma_environment(id="env_1")

    # Created while the agent holds no token: the vault is mounted empty.
    first = await _bind(deps, tenant, _admission(alice.id, agent, env, revision), user="alice")
    (vault,) = fake.vault_named("daimon-shared:")
    assert fake.created[first.ma_session_id]["vault_ids"] == [vault]
    assert fake.urls(vault) == {}

    async def save(url: str, token: str) -> None:
        assert deps.fernet is not None
        await save_agent_mcp_credential(
            sessionmaker=db_session_factory,
            fernet=deps.fernet,
            tenant_id=tenant.id,
            agent_id=agent_uuid,
            mcp_server_url=url,
            plaintext_token=token,
        )

    async def turn(account: uuid.UUID, user: str) -> None:
        prepared = await _bind(deps, tenant, _admission(account, agent, env, revision), user=user)
        assert prepared.reused and prepared.ma_session_id == first.ma_session_id

    await save(_TEAM, "team-v1")
    await save(_DOCS, "docs-v1")
    await turn(bob.id, "bob")
    assert fake.urls(vault) == {_TEAM: "team-v1", _DOCS: "docs-v1"}

    await save(_TEAM, "team-v2")
    async with db_session_factory() as db, db.begin():
        await cred_store.delete_credential(
            db, tenant_id=tenant.id, agent_id=agent_uuid, mcp_server_url=_DOCS
        )
    await turn(alice.id, "alice")
    assert fake.urls(vault) == {_TEAM: "team-v2"}
    assert fake.vault_named("daimon-shared:") == [vault]
    assert not fake.vault_named("daimon-mcp:")


async def test_a_shared_session_without_a_shared_vault_is_left_alone(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    """A session created before shared vaults existed mounts none; MA fixes
    `vault_ids` at create, so reuse never creates or fills one it cannot see."""
    from daimon.testing.server_keys import save_agent_mcp_credential

    tenant = await make_tenant(db_session)
    alice = await make_account(db_session, tenant=tenant)
    bob = await make_account(db_session, tenant=tenant)
    agent = _token_agent(tenant)
    agent_uuid = derive_agent_uuid(tenant_id=tenant.id, ma_agent_id=agent.id)
    revision = await set_channel_backend(
        db_session, channel_ref(tenant.id, "discord", "chan-1"), _SHARED
    )
    await db_session.commit()
    fake = _Fake()
    deps = _vault_deps(db_session_factory, fake)
    assert deps.fernet is not None
    env = ma_environment(id="env_1")
    # No encryption key at create: the session mounts no vault, as before this change.
    first = await _bind(
        replace(deps, fernet=None), tenant, _admission(alice.id, agent, env, revision), user="alice"
    )
    assert fake.created[first.ma_session_id]["vault_ids"] == []
    await save_agent_mcp_credential(
        sessionmaker=db_session_factory,
        fernet=deps.fernet,
        tenant_id=tenant.id,
        agent_id=agent_uuid,
        mcp_server_url=_TEAM,
        plaintext_token="team-agent-token",
    )
    previous = len(fake.requests)

    second = await _bind(deps, tenant, _admission(bob.id, agent, env, revision), user="bob")

    assert second.reused and second.ma_session_id == first.ma_session_id
    assert not fake.vaults
    assert not any("/vaults" in r.url.path for r in fake.requests[previous:])


async def test_two_shared_threads_get_separate_vaults(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    tenant = await make_tenant(db_session)
    alice = await make_account(db_session, tenant=tenant)
    agent = _token_agent(tenant)
    revision = await set_channel_backend(
        db_session, channel_ref(tenant.id, "discord", "chan-1"), _SHARED
    )
    await db_session.commit()
    fake = _Fake()
    deps = _vault_deps(db_session_factory, fake)
    env = ma_environment(id="env_1")
    one = await _bind(deps, tenant, _admission(alice.id, agent, env, revision), user="alice")
    two = await _bind(
        deps, tenant, _admission(alice.id, agent, env, revision), user="alice", thread_id="t-2"
    )
    vaults = fake.vault_named("daimon-shared:")
    assert len(vaults) == 2
    assert (
        fake.created[one.ma_session_id]["vault_ids"] != fake.created[two.ma_session_id]["vault_ids"]
    )


async def test_a_per_caller_session_never_gets_a_shared_vault(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    from daimon.testing.server_keys import save_agent_mcp_credential

    tenant = await make_tenant(db_session)
    alice = await make_account(db_session, tenant=tenant)
    agent = _token_agent(tenant)
    agent_uuid = derive_agent_uuid(tenant_id=tenant.id, ma_agent_id=agent.id)
    fake = _Fake()
    deps = _vault_deps(db_session_factory, fake)
    assert deps.fernet is not None
    await save_agent_mcp_credential(
        sessionmaker=db_session_factory,
        fernet=deps.fernet,
        tenant_id=tenant.id,
        agent_id=agent_uuid,
        mcp_server_url=_TEAM,
        plaintext_token="team-agent-token",
    )
    prepared = await _bind(
        deps, tenant, _admission(alice.id, agent, ma_environment(id="env_1"), None), user="alice"
    )
    (personal,) = fake.vault_named(f"daimon-mcp:{alice.id}:{agent_uuid}")
    assert fake.created[prepared.ma_session_id]["vault_ids"] == [personal]
    assert fake.urls(personal)[_TEAM] == "team-agent-token"
    assert not fake.vault_named("daimon-shared:")


async def test_a_shared_vault_is_never_named_for_an_account(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    from daimon.core.mcp_vault import ensure_shared_mcp_vault
    from daimon.core.mux_backend import resource_scope

    tenant = await make_tenant(db_session)
    alice = await make_account(db_session, tenant=tenant)
    await db_session.commit()
    fake = _Fake()
    with pytest.raises(ValueError, match="never an account"):
        await ensure_shared_mcp_vault(
            build_fake_anthropic(fake.dispatch),
            owner=alice.id,
            agent_id=uuid.uuid4(),
            session_factory=db_session_factory,
            scope=resource_scope(tenant_id=str(tenant.id), account_id=str(alice.id)),
        )
    assert not fake.vaults


async def _record_personal_sign_in(
    session: AsyncSession, *, tenant_id: uuid.UUID, account_id: uuid.UUID, agent_uuid: uuid.UUID
) -> None:
    """One member's finished OAuth sign-in for the agent's `docs` server."""
    now = datetime(2026, 9, 16, 9, 0, tzinfo=UTC)
    request = await requests_store.create_credential_request(
        session,
        token=mint_request_token(),
        kind="mcp_oauth",
        tenant_id=tenant_id,
        agent_id=agent_uuid,
        account_id=account_id,
        target="docs",
        mcp_server_url="https://mcp.example.com/docs",
        requester_platform_user_id="requester-connected",
        channel_id="chan-1",
        expires_at=now + timedelta(minutes=30),
        idempotency_key=uuid.uuid4(),
        target_ma_agent_id="ag_personal",
        target_name="daimon",
        requested_work=None,
    )
    flow = await flows_store.create_flow(
        session,
        state="st_" + uuid.uuid4().hex,
        request_token=request.token,
        tenant_id=tenant_id,
        account_id=account_id,
        agent_id=agent_uuid,
        server_name="docs",
        mcp_server_url="https://mcp.example.com/docs",
        redirect_uri="https://d.example/oauth/mcp/callback",
        code_verifier="verifier",
        expires_at=now + timedelta(minutes=10),
    )
    await flows_store.consume_flow(session, state=flow.state, now=now)
    await mark_flow_completed(session, state=flow.state, now=now)


async def test_shared_app_repo_session_reuse_never_refreshes_a_caller_identity(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from cryptography.fernet import Fernet, MultiFernet
    from daimon.core._models import TenantGitHubRepo
    from daimon.core.config import GithubAppSettings
    from daimon.core.github_app_session import declared_app_repositories
    from daimon.core.stores import github_access, github_app_installations
    from daimon.core.stores.accounts import get_account
    from daimon.core.stores.github_access import AskerNotKnown
    from pydantic import SecretStr

    tenant = await make_tenant(db_session)
    alice = await make_account(db_session, tenant=tenant)
    bob = await make_account(db_session, tenant=tenant)
    agent, env = await _app_agent(db_session, tenant)
    identity = derive_agent_uuid(tenant_id=tenant.id, ma_agent_id=agent.id)
    revision = await set_channel_backend(
        db_session, channel_ref(tenant.id, "discord", "chan-1"), _SHARED
    )
    await github_app_installations.upsert(
        db_session, installation_id=77, account_login="example", repo_full_names=["example/widgets"]
    )
    db_session.add(
        TenantGitHubRepo(
            tenant_id=tenant.id,
            repo_id=101,
            owner_id=1,
            installation_id=77,
            repo_full_name="example/widgets",
            max_access="read",
            authorized_by_github_user_id=2,
            status="active",
            version=1,
        )
    )
    await db_session.flush()
    await github_access.stage_grant(
        db_session,
        tenant_id=tenant.id,
        agent_id=identity,
        repo_id=101,
        baseline_access="none",
        ceiling_access="read",
        granted_by_account_id=None,
    )
    await db_session.commit()
    assert await declared_app_repositories(
        db_session_factory,
        tenant_id=tenant.id,
        agent_id=identity,
        asker=AskerNotKnown.DECLARED_REPOSITORIES,
    )
    from cryptography.hazmat.primitives import serialization
    from cryptography.hazmat.primitives.asymmetric import rsa

    pem = (
        rsa.generate_private_key(public_exponent=65537, key_size=2048)
        .private_bytes(
            serialization.Encoding.PEM,
            serialization.PrivateFormat.PKCS8,
            serialization.NoEncryption(),
        )
        .decode()
    )
    # The real admission/preparation path creates the App workspace offline.
    fake = _Fake()
    deps = replace(
        _deps(db_session_factory, fake),
        fernet=MultiFernet([Fernet(Fernet.generate_key())]),
        agent_github_app=GithubAppSettings(app_id="1", private_key=SecretStr(pem)),
        mcp=McpSettings(public_url="https://mcp.example.com/mcp", jwt_secret=SecretStr("s" * 32)),
    )
    original_client = httpx.AsyncClient

    def github(request: httpx.Request) -> httpx.Response:
        assert request.url.host == "api.github.com"
        assert request.url.path == "/app/installations/77/access_tokens"
        return httpx.Response(
            201, json={"token": "ghs_offline", "expires_at": "2099-01-01T00:00:00Z"}
        )

    monkeypatch.setattr(
        httpx,
        "AsyncClient",
        lambda **kw: original_client(**kw, transport=httpx.MockTransport(github)),
    )
    first = await _bind(deps, tenant, _admission(alice.id, agent, env, revision), user="alice")
    # The thread's own vault for the agent's shared tokens, then the App vault.
    (shared_vault,) = fake.vault_named("daimon-shared:")
    mounted = fake.created[first.ma_session_id]["vault_ids"]
    assert isinstance(mounted, list) and len(mounted) == 2 and mounted[0] == shared_vault
    async with db_session_factory() as db:
        assert await get_account(db, shared_owner(_slot(tenant))) is None
    previous = len(fake.requests)
    second = await _bind(deps, tenant, _admission(bob.id, agent, env, revision), user="bob")
    assert second.reused and second.ma_session_id == first.ma_session_id
    # Reuse touches the thread's own vault only: no caller vault and no JWT.
    touched = {
        request.url.path.split("/")[3]
        for request in fake.requests[previous:]
        if request.url.path.startswith("/v1/vaults/")
    }
    assert touched == {shared_vault}
    assert not any(
        request.method == "POST"
        for request in fake.requests[previous:]
        if "/credentials" in request.url.path
    )
    assert not fake.vault_named("daimon-mcp:")
