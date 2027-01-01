"""`/api/channels/{id}/settings`, its writes, and `/api/channel-defaults`."""

from __future__ import annotations

from collections.abc import AsyncIterator, Collection, Mapping
from contextlib import asynccontextmanager
from datetime import UTC, datetime
from pathlib import Path

import pytest
from daimon.adapters.web import channels as channels_module
from daimon.core import routine_service
from daimon.core.authz import Subject
from daimon.core.config import Settings, TurnSettings
from daimon.core.defaults.metadata import (
    MA_METADATA_KEY_MANAGED,
    MA_METADATA_KEY_NAME,
    MA_METADATA_KEY_READER_OF,
    MA_METADATA_KEY_READER_SOURCE,
)
from daimon.core.features.service import set_workspace_feature
from daimon.core.platform_names import ChannelSighting
from daimon.core.routine_service import RoutineRefused
from daimon.core.stores import agent_tool_rules
from daimon.core.stores.connections import create_connection
from daimon.core.stores.domain import FeatureTarget, WebPersonRow
from daimon.core.stores.feature_values import set_feature_value
from daimon.core.stores.platform_names import upsert_channel_names
from daimon.core.stores.tenants import get_tenant
from daimon.testing.builders import new_routine
from daimon.testing.turn_router import AGENT_ID
from httpx import AsyncClient
from mux.testing.drivers.anthropic.ma_models import DEFAULT_AGENT_NAME
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from .agent_support import (
    OWN,
    agent_client,
    agent_people,
    make_admin,
    provider_choice,
    sign_in_token,
)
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


NOTES = "https://notes.example.com/mcp"
RULES_URL = "/api/channels/c1/tool-rules"


@asynccontextmanager
async def _helper_in_c1(
    db_session: AsyncSession,
    factory: async_sessionmaker[AsyncSession],
    *,
    stamped: Mapping[str, Mapping[str, str]] | None = None,
    **others: str,
) -> AsyncIterator[tuple[AsyncClient, WebPersonRow]]:
    """An admin of a workspace with `#general`, a connection and the agent `helper`, whose
    ID is `ag_w`, beside `others`: an ID, and that agent's name; `stamped` adds metadata."""
    agents, admin, _member = await agent_people(
        db_session, mcp_servers=[{"type": "url", "name": "notes", "url": NOTES}]
    )
    agents.others = [
        agents.agent.model_copy(
            update={
                "id": other,
                "name": name,
                "metadata": {
                    **agents.agent.metadata,
                    MA_METADATA_KEY_NAME: name,
                    **(stamped or {}).get(other, {}),
                },
            }
        )
        for other, name in others.items()
    ]
    await make_admin(factory, admin)
    async with factory.begin() as db:
        tenant = await get_tenant(db, admin.tenant_id)
        assert tenant is not None
        await create_connection(
            db, tenant_id=tenant.id, key="notes", name="Notes", sign_in="none", url=NOTES,
            signed_server=None, added_by=None,
        )  # fmt: skip
        await upsert_channel_names(
            db, tenant_id=tenant.id, platform=tenant.platform,
            names={"c1": ChannelSighting("general")},
        )  # fmt: skip
    token = await sign_in_token(factory, admin)
    async with agent_client(agents, tenant.id, factory, token, with_turns=True) as client:
        client.headers.update(OWN)
        yield client, admin


async def _put_rule(client: AsyncClient, **more: object) -> tuple[int, str | None]:
    change = {"tool": "notes/write", "expected_revision": 0, **more}
    answer = await client.put(RULES_URL, json=change)
    return answer.status_code, answer.json().get("detail")


async def test_a_tool_rule_stays_with_the_agent_it_was_shown_for(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    """Two agents have one name and no rule yet, so both are at revision 0."""
    nobody = (422, "Pick an agent from this workspace.")
    async with _helper_in_c1(db_session, db_session_factory, ag_namesake="helper") as (client, _):
        assert await _put_rule(client, agent_id="ag_namesake", rule="deny") == (200, None)
        assert await _put_rule(client, agent_id="ag_w", rule="ask") == (200, None)
        assert await _put_rule(client, agent_id="ag_gone", rule="ask") == nobody
        # A page opened before the release sends the name, which is no one agent's here.
        assert await _put_rule(client, agent="helper", rule="ask") == nobody
        assert await _put_rule(client, rule="ask") == nobody
        shown = (await client.get("/api/channels/c1/settings")).json()
    rules = shown["tool_rules"]["rules"]
    assert {(r["agent_id"], r["rule"], r["revision"]) for r in rules} == {
        ("ag_namesake", "deny", 1),
        ("ag_w", "ask", 1),
    }


async def test_an_agent_named_like_anothers_id_is_shown_as_itself(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    """A page opened before the release looks an agent up by its name, a newer one by its ID."""
    async with _helper_in_c1(db_session, db_session_factory, ag_b="ag_w") as (client, _):
        assert await _put_rule(client, agent_id="ag_w", rule="deny") == (200, None)
        assert await _put_rule(client, agent="ag_w", rule="ask") == (200, None)
        shown = (await client.get("/api/channels/c1/settings")).json()
    assert {(r["agent"], r["agent_id"], r["rule"]) for r in shown["tool_rules"]["rules"]} == {
        ("helper", "ag_w", "deny"),
        ("ag_w", "ag_b", "ask"),
    }
    assert {key: ref["id"] for key, ref in shown["agents"].items()} == {
        "helper": "ag_w",
        "ag_w": "ag_b",
    }
    assert {key: ref["name"] for key, ref in shown["agents_by_id"].items()} == {
        "ag_w": "helper",
        "ag_b": "ag_w",
    }


async def test_the_renamed_built_in_agent_answers_to_its_old_name_and_to_its_id(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    """A rule from before the rename still names it `daimon`."""
    built_in = {"ag_b": {MA_METADATA_KEY_MANAGED: "true"}}
    async with _helper_in_c1(db_session, db_session_factory, stamped=built_in, ag_b="default") as (
        client,
        _,
    ):
        assert await _put_rule(client, agent="daimon", rule="ask") == (200, None)
        assert await _put_rule(client, agent_id="ag_b", rule="deny", expected_revision=1) == (
            200,
            None,
        )
        shown = (await client.get("/api/channels/c1/settings")).json()
    rules = shown["tool_rules"]["rules"]
    assert [(r["agent_id"], r["rule"], r["revision"]) for r in rules] == [("ag_b", "deny", 2)]


async def test_an_old_name_that_another_agent_has_now_is_nobodys(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    built_in = {"ag_b": {MA_METADATA_KEY_MANAGED: "true"}}
    async with _helper_in_c1(
        db_session, db_session_factory, stamped=built_in, ag_b="default", ag_own="daimon"
    ) as (client, _):
        assert await _put_rule(client, agent="daimon", rule="ask") == (
            422,
            "Pick an agent from this workspace.",
        )
        assert await _put_rule(client, agent_id="ag_own", rule="ask") == (200, None)


async def test_a_reports_reader_does_not_take_its_agents_name(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    reader = {"ag_r": {MA_METADATA_KEY_READER_OF: "ag_w", MA_METADATA_KEY_READER_SOURCE: "helper"}}
    async with _helper_in_c1(
        db_session, db_session_factory, stamped=reader, ag_r="helper-reader"
    ) as (client, _):
        assert await _put_rule(client, agent="helper", rule="ask") == (200, None)
        shown = (await client.get("/api/channels/c1/settings")).json()
    assert [(r["agent_id"], r["rule"]) for r in shown["tool_rules"]["rules"]] == [("ag_w", "ask")]


async def test_an_admin_who_sees_no_agents_gets_no_id_and_still_changes_a_rule_by_name(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    async with _helper_in_c1(db_session, db_session_factory) as (client, admin):
        assert await _put_rule(client, agent_id="ag_w", rule="deny") == (200, None)
        async with db_session_factory.begin() as db:
            await set_workspace_feature(
                db, None, tenant_id=admin.tenant_id, platform="web", key="web.agents",
                value="off", account_id=admin.account_id, surface="web",
            )  # fmt: skip
        shown = (await client.get("/api/channels/c1/settings")).json()
        assert await _put_rule(client, agent="helper", rule="ask", expected_revision=1) == (
            200,
            None,
        )
        after = (await client.get("/api/channels/c1/settings")).json()["tool_rules"]
    [rule] = shown["tool_rules"]["rules"]
    assert (shown["tool_rules"]["editable"], rule["agent"], rule["agent_id"]) == (
        True,
        "helper",
        None,
    )
    assert shown["agents"] == {"helper": {"id": None, "name": "Private agent", "avatar": None}}
    assert shown["agents_by_id"] == {}
    assert [(r["agent_id"], r["rule"], r["revision"]) for r in after["rules"]] == [(None, "ask", 2)]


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
