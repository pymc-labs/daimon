"""`/api/channels/{id}/settings`, its writes, and `/api/channel-defaults`."""

from __future__ import annotations

from collections.abc import Collection
from datetime import UTC, datetime
from pathlib import Path

import httpx
import pytest
from daimon.adapters.web import channels as channels_module
from daimon.core import routine_service
from daimon.core.access_policy import TenantAccessPolicy
from daimon.core.authz import Subject
from daimon.core.config import Settings, TurnSettings
from daimon.core.defaults.metadata import MA_METADATA_KEY_CHANNEL_COPY
from daimon.core.routine_service import RoutineRefused
from daimon.core.spaces import from_yaml_spaces
from daimon.core.stores import access_policy, agent_tool_rules
from daimon.core.stores.access_policy import set_access_policy
from daimon.core.stores.connections import create_connection
from daimon.core.stores.domain import FeatureTarget
from daimon.core.stores.feature_values import set_feature_value
from daimon.testing.builders import new_routine
from daimon.testing.db import archive_policy_condition
from daimon.testing.ma_models import ma_agent
from daimon.testing.turn_router import AGENT_ID
from mux.testing.drivers.anthropic.ma import FakeMAState, build_fake_anthropic, make_fake_ma_handler
from mux.testing.drivers.anthropic.ma_models import DEFAULT_AGENT_NAME
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from .agent_support import provider_choice
from .conftest import WebClientFactory
from .test_channels_routes import _channels  # pyright: ignore[reportPrivateUsage]

_WRITES: list[tuple[str, dict[str, object]]] = [
    ("/api/channels/c1/environment", {"environment": None, "expected": None}),
    (
        "/api/channels/c1/tool-rules",
        {"agent": "a", "tool": "x/y", "rule": None, "expected_revision": 0},
    ),
    ("/api/channel-defaults/agent", {"agent": None, "expected": None}),
]


@pytest.mark.parametrize(
    ("kind", "status", "detail"),
    [
        ("space", 422, "helper answers for clients. Give those Spaces another agent first."),
        ("unreadable", 503, "The access settings could not be read. Try again later."),
        ("busy", 503, "policy is busy, try again"),
    ],
)
async def test_channel_copy_retire_refusals_use_the_channel_error_response(
    kind: str,
    status: int,
    detail: str,
    web_client: WebClientFactory,
    committing_sessionmaker: async_sessionmaker[AsyncSession],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    state = FakeMAState()
    provider = make_fake_ma_handler(state)

    def serve(request: httpx.Request) -> httpx.Response:
        assert not request.url.path.endswith("/archive")
        return provider(request)

    async with build_fake_anthropic(serve) as anthropic:

        def with_agents(*args: object, **kwargs: object):
            return web_client(*args, **kwargs, anthropic=anthropic)

        async with _channels(with_agents, committing_sessionmaker, tmp_path) as admin:
            tenant_id = admin.ws.tenant_id
            copy = ma_agent(
                id="ag_w",
                name="helper",
                tenant_id=tenant_id,
                metadata={MA_METADATA_KEY_CHANNEL_COPY: "c1"},
            )
            state.agents[copy.id] = copy.model_dump(mode="json")
            url = "/api/channels/c1/channel-copy/retire"
            body = {"name": "helper", "agent_id": "ag_w"}
            if kind == "space":
                spaces = from_yaml_spaces(
                    {"clients": {"guest_roles": ["456"], "agent": "helper"}}, strict_ids=False
                )
                async with committing_sessionmaker.begin() as session:
                    await set_access_policy(
                        session,
                        tenant_id=tenant_id,
                        policy=TenantAccessPolicy.model_validate(spaces),
                    )
                response = await admin.client.post(url, json=body)
            else:
                with monkeypatch.context() as patch:
                    patch.setattr(access_policy, "POLICY_LOCK_RETRY_S", 0)
                    async with archive_policy_condition(
                        committing_sessionmaker, tenant_id=tenant_id, kind=kind
                    ):
                        response = await admin.client.post(url, json=body)
    assert response.status_code == status
    assert response.json()["detail"] == detail


async def test_members_read_settings_but_never_write(
    web_client: WebClientFactory,
    db_session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
) -> None:
    async with _channels(web_client, db_session_factory, tmp_path) as admin:
        admin.as_member()
        defaults = await admin.client.get("/api/channel-defaults")
        writes = [(await admin.client.put(url, json=body)).status_code for url, body in _WRITES]

    assert defaults.status_code == 200, defaults.text
    assert writes == [403] * len(_WRITES)


async def test_the_channel_settings_carry_a_link_and_the_tool_rule_state(
    web_client: WebClientFactory,
    db_session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
) -> None:
    async with _channels(web_client, db_session_factory, tmp_path) as admin:
        settings = (await admin.client.get("/api/channels/c1/settings")).json()

    assert settings["link"] is not None and settings["link"].endswith("/c1")
    assert settings["tool_rules"]["editable"] is True, (
        "an admin may keep rules for a connection with tool safety off"
    )


async def test_the_channel_settings_say_which_tool_rules_count_with_tool_safety_off(
    web_client: WebClientFactory,
    db_session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
) -> None:
    """Claim 6: the rule of a connection's address counts, any other does not."""
    notes, plain = "https://notes.example.com/mcp", "https://plain.example.com/mcp"
    async with _channels(web_client, db_session_factory, tmp_path) as admin:
        tenant_id = admin.ws.tenant_id
        async with db_session_factory.begin() as db:
            await create_connection(
                db, tenant_id=tenant_id, key="notes", name="Notes", sign_in="none", url=notes,
                signed_server=None, added_by=None,
            )  # fmt: skip
            for key, url in (("notes/write", notes), ("plain/read", plain)):
                await agent_tool_rules.set_rule(
                    db, tenant_id=tenant_id, agent_id=str(AGENT_ID), agent_name="helper",
                    tool_key=key, channel_id="c1", server_url=url, rule="deny",
                    set_by="admin", actor=Subject(is_admin=True),
                )  # fmt: skip
        settings = (await admin.client.get("/api/channels/c1/settings")).json()

    rules = settings["tool_rules"]
    assert rules["editable"] is True and rules["active"] is False
    assert rules["connection_urls"] == [notes]
    assert {r["tool"]: r["active"] for r in rules["rules"]} == {
        "notes/write": True, "plain/read": False,
    }  # fmt: skip


async def test_workspace_defaults_give_value_and_source_apart(
    web_client: WebClientFactory,
    db_session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
) -> None:
    async with _channels(web_client, db_session_factory, tmp_path) as admin:
        before = (await admin.client.get("/api/channel-defaults")).json()

    assert set(before["agent"]) == {"value", "source"}


async def test_a_thread_override_lists_and_clears(
    web_client: WebClientFactory,
    db_session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
) -> None:
    async with _channels(web_client, db_session_factory, tmp_path) as admin:
        async with db_session_factory.begin() as db:
            await set_feature_value(
                db,
                tenant_id=admin.ws.tenant_id,
                target=FeatureTarget("thread", channel_id="c1", thread_key="t1"),
                key="progress_plans",
                value="off",
                set_by=None,
                surface="web",
            )
        listed = (await admin.client.get("/api/channels/c1/settings")).json()["threads"]
        cleared = await admin.client.post(
            "/api/channels/c1/threads/clear", json={"thread_id": "t1", "kind": "progress_plans"}
        )
        again = await admin.client.post(
            "/api/channels/c1/threads/clear", json={"thread_id": "t1", "kind": "progress_plans"}
        )
        after = (await admin.client.get("/api/channels/c1/settings")).json()["threads"]

    assert listed == [{"thread_id": "t1", "name": None, "kind": "progress_plans", "value": "off"}]
    assert (cleared.status_code, again.status_code) == (200, 409)
    assert after == []


async def test_a_members_drawer_opens_when_routines_cannot_be_checked(
    web_client: WebClientFactory,
    db_session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async def shown(
        _runtime: object, *, channel_ids: Collection[str], **_: object
    ) -> frozenset[str]:
        return frozenset(channel_ids)

    def refused(*_: object, **__: object) -> object:
        raise RoutineRefused("not available")

    monkeypatch.setattr(channels_module, "readable_channels", shown)
    monkeypatch.setattr(routine_service, "isolation_view_loader", refused)
    async with _channels(web_client, db_session_factory, tmp_path) as admin:
        admin.as_member()
        empty = await admin.client.get("/api/channels/c1/settings")
        async with db_session_factory.begin() as db:
            await new_routine(
                db,
                admin.ws.tenant_id,
                created_by_user_id=str(admin.member.id),
                agent_id=AGENT_ID,
                agent_name=DEFAULT_AGENT_NAME,
                cron_expr="0 9 * * *",
                trigger_message="mine",
                next_fire_at=datetime(2030, 1, 1, tzinfo=UTC),
                destination_kind="channel",
                destination_id="c1",
                channel_id="c1",
            )
        refusal = await admin.client.get("/api/channels/c1/settings")

    assert empty.status_code == 200 and empty.json()["routines"] == []
    assert refusal.status_code == 200 and refusal.json()["routines"] == []


async def test_a_member_reads_no_spend_or_budget_and_only_the_routines_they_may_list(
    web_client: WebClientFactory,
    db_session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async def shown(
        _runtime: object, *, channel_ids: Collection[str], **_: object
    ) -> frozenset[str]:
        return frozenset(channel_ids)

    monkeypatch.setattr(channels_module, "readable_channels", shown)
    async with _channels(web_client, db_session_factory, tmp_path) as admin:
        async with db_session_factory.begin() as db:
            for owner, message in ((str(admin.member.id), "mine"), ("someone-else", "theirs")):
                await new_routine(
                    db,
                    admin.ws.tenant_id,
                    created_by_user_id=owner,
                    agent_id=AGENT_ID,
                    agent_name=DEFAULT_AGENT_NAME,
                    cron_expr="0 9 * * *",
                    trigger_message=message,
                    next_fire_at=datetime(2030, 1, 1, tzinfo=UTC),
                    destination_kind="channel",
                    destination_id="c1",
                    channel_id="c1",
                )
        as_admin = (await admin.client.get("/api/channels/c1/settings")).json()
        admin.as_member()
        listed = (await admin.client.get("/api/channels")).json()["channels"]
        one = (await admin.client.get("/api/channels/c1")).json()
        settings = (await admin.client.get("/api/channels/c1/settings")).json()

    assert as_admin["spend"] is not None and len(as_admin["routines"]) == 2
    assert {r["id"] for r in listed} >= {"web", "c1"}, "the member lists the channels they can read"
    assert all(r["spend"] is None and r["budget"] is None for r in listed), "no figures in rows"
    assert one["spend"] is None and one["budget"] is None and one["budget_editable"] is False
    assert settings["spend"] is None, "a member reads nobody's spend"
    assert len(settings["routines"]) == 1, (
        "only the member's own routine, as the routine list shows"
    )


async def test_settings_name_the_agents_they_mention_and_a_missing_one_is_null(
    web_client: WebClientFactory,
    db_session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
) -> None:
    async with _channels(web_client, db_session_factory, tmp_path) as admin:
        async with db_session_factory.begin() as db:
            await new_routine(
                db,
                admin.ws.tenant_id,
                created_by_user_id=str(admin.member.id),
                agent_id=AGENT_ID,
                agent_name="ghost",
                cron_expr="0 9 * * *",
                trigger_message="hi",
                next_fire_at=datetime(2030, 1, 1, tzinfo=UTC),
                destination_kind="channel",
                destination_id="c1",
                channel_id="c1",
            )
        settings = (await admin.client.get("/api/channels/c1/settings")).json()

    assert settings["agents"]["ghost"] == {"id": None, "name": None, "avatar": None}
    assert settings["routines"][0]["title"] == "hi"


_PINNING = Settings(
    _env_file=None,  # pyright: ignore[reportCallIssue]
    database={"url": "postgresql+asyncpg://u:p@h/db"},  # pyright: ignore[reportArgumentType]
    turn=TurnSettings(channel_backends=True),
)


@pytest.mark.usefixtures("provider_keys")
async def test_an_admin_pins_a_channel_to_another_providers_model(
    web_client: WebClientFactory,
    db_session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The settings list the pinnable models, a pin is set, and a stale or unallowed one is refused."""
    async with _channels(web_client, db_session_factory, tmp_path, settings=_PINNING) as admin:
        provider_choice(monkeypatch, "openai")
        before = (await admin.client.get("/api/channels/c1/settings")).json()
        value = "openai:gpt-6-astra"
        pinned = await admin.client.post(
            "/api/channels/c1/provider-pin", json={"value": value, "expected_local": None}
        )
        after = (await admin.client.get("/api/channels/c1/settings")).json()
        stale = await admin.client.post(
            "/api/channels/c1/provider-pin", json={"value": value, "expected_local": None}
        )
        refused = await admin.client.post(
            "/api/channels/c1/provider-pin",
            json={
                "value": "gemini:gemini-4-argon",
                "expected_local": after["provider_pin"]["local"],
            },
        )

    assert value in [c["value"] for c in before["pin_choices"]], "an allowed model is pinnable"
    assert before["provider_pin"] is None, "nothing is pinned yet"
    assert pinned.status_code == 200, pinned.text
    assert after["provider_pin"] is not None, "the pin is read back"
    assert stale.status_code == 409, "a pin set against a stale read is refused"
    assert refused.status_code == 422, "a provider the workspace has not allowed is refused"
