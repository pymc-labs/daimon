"""Installs and removals through the real route: the team is recorded, welcomed, forgotten."""

from __future__ import annotations

import asyncio
import uuid

import pytest
from daimon.adapters.teams import installations as adapter_installations
from daimon.adapters.teams.installations import (
    chat_link,
    welcome_message,
    welcome_text,
)
from daimon.core.config import AllowedWorkspacesSettings
from daimon.core.ma_identity import derive_tenant_uuid
from daimon.core.stores import erasure_work, tenant_retirement
from daimon.core.stores.teams_installations import (
    delete_teams_installation,
    get_teams_installation,
    list_teams_installations,
)
from daimon.core.stores.tenants import get_tenant, set_provision_status
from daimon.testing.factories import make_account
from sqlalchemy import text
from sqlalchemy.exc import OperationalError
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker

from .conftest import (
    BOT_ACCOUNT_ID,
    ENTRA_TENANT_ID,
    SERVICE_URL,
    TEAM_GROUP_ID,
    TeamsApiFake,
    build_teams_runtime,
    make_channel_activity,
    make_message_activity,
    patched_turns,
    post_activity,
    running_service,
)

pytestmark = pytest.mark.usefixtures("entra_env", "stub_bot_token", "provisioned_tenant")

TEAM = "19:team@thread.tacv2"
TENANT = derive_tenant_uuid(platform="teams", workspace_id=ENTRA_TENANT_ID)


def _installation(
    action: str, *, tenant: str = ENTRA_TENANT_ID, team: str = TEAM
) -> dict[str, object]:
    return {
        "type": "installationUpdate",
        "action": action,
        "id": f"install-{uuid.uuid4()}",
        "channelId": "msteams",
        "serviceUrl": SERVICE_URL,
        "from": {"id": "29:installer", "aadObjectId": str(uuid.UUID(int=9))},
        "recipient": {"id": BOT_ACCOUNT_ID, "name": "daimon"},
        "conversation": {
            "id": team,
            "conversationType": "channel",
            "isGroup": True,
            "tenantId": tenant,
        },
        "channelData": {
            "tenant": {"id": tenant},
            "team": {"id": team, "name": "Research", "aadGroupId": TEAM_GROUP_ID},
            "channel": {"id": team},
        },
    }


async def _row(factory: async_sessionmaker[AsyncSession]) -> object:
    async with factory() as session:
        return await get_teams_installation(session, tenant_id=TENANT, team_id=TEAM)


async def test_an_install_records_the_team_and_welcomes_it_and_a_removal_forgets_it(
    db_session_factory: async_sessionmaker[AsyncSession], teams_api_fake: TeamsApiFake
) -> None:
    async with running_service(build_teams_runtime(db_session_factory), teams_api_fake) as service:
        await post_activity(service, _installation("add"))
        row = await _row(db_session_factory)
        assert row is not None and row.group_id == TEAM_GROUP_ID and row.name == "Research"
        [welcome] = teams_api_fake.activity_requests
        assert f"/v3/conversations/{TEAM}/activities" in welcome.url
        [card] = [a["content"] for a in welcome.body["attachments"]]
        assert "@mention me in a post or a reply to ask something." in str(card["body"])
        [action_set] = [e for e in card["body"] if e["type"] == "ActionSet"]
        assert action_set["actions"] == [
            {
                "type": "Action.OpenUrl",
                "title": "Open chat",
                "url": f"https://teams.microsoft.com/l/chat/0/0?users={BOT_ACCOUNT_ID}",
            }
        ], "one click opens the 1:1 chat the welcome names"
        assert "style" not in str(card["body"]), "a welcome is neutral, not red"

        await post_activity(service, _installation("remove"))
        assert await _row(db_session_factory) is None


async def _archived(factory: async_sessionmaker[AsyncSession]) -> bool:
    async with factory() as session:
        tenant = await get_tenant(session, TENANT)
    assert tenant is not None, "the tenant row stays through removals"
    return tenant.archived_at is not None


@pytest.mark.parametrize("legacy_restored", [False, True], ids=["completed", "legacy_restored"])
async def test_removing_the_last_team_archives_the_tenant_and_an_install_restores_it(
    db_committing_engine: AsyncEngine,
    teams_api_fake: TeamsApiFake,
    monkeypatch: pytest.MonkeyPatch,
    legacy_restored: bool,
) -> None:
    db_session_factory = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    other = "19:other@thread.tacv2"
    reprovisions = []
    async with running_service(build_teams_runtime(db_session_factory), teams_api_fake) as service:
        monkeypatch.setattr(service.turns, "reprovision", lambda: reprovisions.append(TENANT))
        await post_activity(service, _installation("add"))
        await post_activity(service, _installation("add", team=other))
        await post_activity(service, _installation("remove"))
        assert not await _archived(db_session_factory), "another team still has the app"

        async with db_session_factory.begin() as writer:
            await writer.execute(
                text("UPDATE tenants SET retired_at = clock_timestamp() WHERE id = :id"),
                {"id": TENANT},
            )
        await post_activity(service, _installation("remove", team=other))
        assert await _archived(db_session_factory), "removal from the last team archives"

        async with db_session_factory.begin() as writer:
            archived = await get_tenant(writer, TENANT)
            assert archived is not None and archived.retired_at is None, (
                "last removal clears the stale completion"
            )
            assert archived.archived_at is not None
            await writer.execute(
                text(
                    "UPDATE tenants SET retired_at = archived_at, "
                    "archived_at = CASE WHEN :legacy THEN NULL ELSE archived_at END WHERE id = :id"
                ),
                {"id": TENANT, "legacy": legacy_restored},
            )
            await writer.execute(
                text("""INSERT INTO tenant_retirements (tenant_id, pending)
                     VALUES (:id, '{"sessions": ["item-1"]}')"""),
                {"id": TENANT},
            )
            account = await make_account(writer, id=uuid.UUID(int=1), tenant=archived)
            saved = await erasure_work.ensure_work(
                writer,
                account_id=account.id,
                workspace=f"teams:{ENTRA_TENANT_ID}",
                server="records",
                issuer="daimon",
                origin="https://records.example:443",
            )
        await post_activity(service, _installation("add"))
        assert reprovisions == [TENANT], "restoring the pair requests provisioning exactly once"
        await post_activity(service, _installation("add"))
        assert reprovisions == [TENANT], "a live installation does not request another provisioning"
        assert not await _archived(db_session_factory), "installing again clears the archive"
        async with db_session_factory() as observer:
            restored = await get_tenant(observer, TENANT)
            assert restored is not None and restored.retired_at is None
            assert await tenant_retirement.get_work(observer, tenant_id=TENANT) is None
            assert await erasure_work.for_account(observer, account_id=account.id) == (saved,)


async def test_a_personal_install_welcomes_the_chat_with_a_neutral_card(
    db_session_factory: async_sessionmaker[AsyncSession], teams_api_fake: TeamsApiFake
) -> None:
    chat = "a:1personal-chat"
    install = _installation("add")
    install["conversation"] = {
        "id": chat,
        "conversationType": "personal",
        "tenantId": ENTRA_TENANT_ID,
    }
    install["channelData"] = {"tenant": {"id": ENTRA_TENANT_ID}}
    async with running_service(build_teams_runtime(db_session_factory), teams_api_fake) as service:
        await post_activity(service, install)
    [welcome] = teams_api_fake.activity_requests
    [card] = [a["content"] for a in welcome.body["attachments"]]
    [block] = card["body"]
    assert block["type"] == "TextBlock" and block["text"] == welcome_text("daimon", team=False)


def test_the_welcomes_say_what_to_do_in_the_place_they_are_sent() -> None:
    assert welcome_text("Daimon", team=False) == (
        "👋 I'm Daimon. I help with questions and data.\n\n"
        "Ask a question or send me a data file.\n\n"
        'To set things up, say "help me set up". '
        "Send `help` for the rest."
    )
    assert welcome_text("Daimon", team=True) == (
        "👋 I'm Daimon. I answer in the thread where you mention me.\n\n"
        "@mention me in a post or a reply to ask something.\n\n"
        'For setup, open a chat with me and say "help me set up".'
    )


@pytest.mark.parametrize(
    ("bot_id", "link"),
    [
        ("28:abc-123", "https://teams.microsoft.com/l/chat/0/0?users=28:abc-123"),
        ("29:a-person", None),
        ("", None),
        (None, None),
    ],
)
def test_the_chat_link_is_built_only_from_a_bot_account_id(
    bot_id: str | None, link: str | None
) -> None:
    assert chat_link(bot_id) == link


def test_a_team_welcome_without_a_bot_id_is_a_neutral_card_without_a_button() -> None:
    message = welcome_message("Daimon", team=True, bot_id=None)
    [attachment] = message.attachments or []
    [block] = attachment.content.body
    assert block.text == welcome_text("Daimon", team=True)


async def test_a_group_chat_install_posts_no_welcome(
    db_session_factory: async_sessionmaker[AsyncSession], teams_api_fake: TeamsApiFake
) -> None:
    chat = "19:group@thread.v2"
    install = _installation("add")
    install["conversation"] = {
        "id": chat,
        "conversationType": "groupChat",
        "tenantId": ENTRA_TENANT_ID,
    }
    install["channelData"] = {"tenant": {"id": ENTRA_TENANT_ID}}
    async with running_service(build_teams_runtime(db_session_factory), teams_api_fake) as service:
        await post_activity(service, install)
    assert teams_api_fake.activity_requests == []


async def test_another_organisations_install_records_nothing(
    db_session_factory: async_sessionmaker[AsyncSession], teams_api_fake: TeamsApiFake
) -> None:
    async with running_service(build_teams_runtime(db_session_factory), teams_api_fake) as service:
        await post_activity(service, _installation("add", tenant=str(uuid.UUID(int=77))))
    assert await _row(db_session_factory) is None
    assert not teams_api_fake.activity_requests


async def test_a_channel_mention_records_a_team_installed_before_tracking(
    db_session_factory: async_sessionmaker[AsyncSession], teams_api_fake: TeamsApiFake
) -> None:
    """Teams installed before this release are found on their next activity."""
    with patched_turns():
        async with running_service(
            build_teams_runtime(db_session_factory), teams_api_fake
        ) as service:
            await post_activity(service, make_channel_activity())
            await service.turns.drain(timeout=30)
    row = await _row(db_session_factory)
    assert row is not None and row.group_id == TEAM_GROUP_ID, "resolved via team details"


def _chat_install(action: str, chat: str) -> dict[str, object]:
    install = _installation(action)
    install["conversation"] = {
        "id": chat,
        "conversationType": "personal",
        "tenantId": ENTRA_TENANT_ID,
    }
    install["channelData"] = {"tenant": {"id": ENTRA_TENANT_ID}}
    return install


async def test_a_one_to_one_chat_keeps_the_tenant_unarchived_until_it_is_removed_too(
    db_session_factory: async_sessionmaker[AsyncSession], teams_api_fake: TeamsApiFake
) -> None:
    chat = "a:1personal-chat"
    async with running_service(build_teams_runtime(db_session_factory), teams_api_fake) as service:
        await post_activity(service, _installation("add"))
        await post_activity(service, _chat_install("add", chat))
        await post_activity(service, _installation("remove"))
        assert not await _archived(db_session_factory), "a 1:1 chat still has the app"
        async with db_session_factory() as session:
            assert await list_teams_installations(session, tenant_id=TENANT) == [], (
                "a chat is never listed as a team"
            )

        await post_activity(service, _chat_install("remove", chat))
        assert await _archived(db_session_factory), "removing the last installation archives"


@pytest.mark.parametrize("legacy_restored", [False, True], ids=["completed", "legacy_restored"])
async def test_activity_from_an_archived_organisation_clears_the_archive(
    db_committing_engine: AsyncEngine,
    teams_api_fake: TeamsApiFake,
    monkeypatch: pytest.MonkeyPatch,
    legacy_restored: bool,
) -> None:
    """A tenant archived while still in use (nothing recorded for it) comes back on its
    next message, before the archive can age into retirement."""
    sm = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    events = []
    with patched_turns():
        async with running_service(build_teams_runtime(sm), teams_api_fake) as service:
            monkeypatch.setattr(service.turns, "reprovision", lambda: events.append(TENANT))
            await set_provision_status(sm, tenant_id=TENANT, archive=True)
            async with sm.begin() as writer:
                await writer.execute(
                    text(
                        "UPDATE tenants SET retired_at = archived_at, "
                        "archived_at = CASE WHEN :legacy THEN NULL ELSE archived_at END WHERE id = :id"
                    ),
                    {"id": TENANT, "legacy": legacy_restored},
                )
                await writer.execute(
                    text("""INSERT INTO tenant_retirements (tenant_id, pending)
                         VALUES (:id, '{"sessions": ["item-1"]}')"""),
                    {"id": TENANT},
                )
            await post_activity(service, make_channel_activity())
            await service.turns.drain(timeout=30)
    assert events == [TENANT]
    async with sm() as observer:
        row = await get_tenant(observer, TENANT)
        assert row is not None and (row.archived_at, row.retired_at) == (None, None)
        assert await tenant_retirement.get_work(observer, tenant_id=TENANT) is None


async def test_a_chat_recorded_after_the_last_removal_archived_clears_the_archive(
    db_committing_engine: AsyncEngine,
    teams_api_fake: TeamsApiFake,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A new chat's first message racing the last removal: the removal archives first, the
    chat row lands after it, and the tenant must not stay archived while the chat is live."""
    sm = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    submitted = asyncio.Event()
    chat_pid = None
    real_record = adapter_installations.record_teams_chat

    async def record(session, **kwargs):
        nonlocal chat_pid
        chat_pid = await session.scalar(text("SELECT pg_backend_pid()"))
        submitted.set()
        return await real_record(session, **kwargs)

    monkeypatch.setattr(adapter_installations, "record_teams_chat", record)
    async with running_service(build_teams_runtime(sm), teams_api_fake) as service:
        events = []
        monkeypatch.setattr(service.turns, "reprovision", lambda: events.append(TENANT))
        await post_activity(service, _installation("add"))  # the live check has just run
        with patched_turns():
            async with asyncio.TaskGroup() as tasks, sm.begin() as writer:
                writer_pid = await writer.scalar(text("SELECT pg_backend_pid()"))
                assert await delete_teams_installation(writer, tenant_id=TENANT, team_id=TEAM)
                tasks.create_task(
                    post_activity(service, make_message_activity(conversation_id="a:1new-chat"))
                )
                async with asyncio.timeout(4):
                    await submitted.wait()
                    async with sm() as observer:
                        assert (
                            len(
                                {
                                    chat_pid,
                                    writer_pid,
                                    await observer.scalar(text("SELECT pg_backend_pid()")),
                                }
                            )
                            == 3
                        )
                        for _ in range(80):
                            blockers = await observer.scalar(
                                text("SELECT pg_blocking_pids(:pid)"), {"pid": chat_pid}
                            )
                            if writer_pid in blockers:
                                break
                        else:
                            pytest.fail("the new chat never waited for the last removal")
            await service.turns.drain(timeout=30)
    assert events == [TENANT], "the chat restores the pair only after the archive commits"
    async with sm() as observer:
        row = await get_tenant(observer, TENANT)
        assert row is not None and (row.archived_at, row.retired_at) == (None, None)


_OTHER_ORG = AllowedWorkspacesSettings(teams=("6f2e8c1a-0000-4000-8000-000000000001",))


@pytest.fixture
def ops_alerts(monkeypatch: pytest.MonkeyPatch) -> list[str]:
    sent: list[str] = []
    # patch-ok: the ops webhook is an outbound edge; the test only records what would be sent.
    monkeypatch.setattr(
        adapter_installations, "alert_ops", lambda _url, *, key, message: sent.append(key)
    )
    return sent


async def _refused_sees_nothing(
    factory: async_sessionmaker[AsyncSession],
    api: TeamsApiFake,
    alerts: list[str],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Install and message from an organisation the list refuses: no welcome, nothing kept."""
    reprovisions: list[uuid.UUID] = []
    runtime = build_teams_runtime(factory, allowed_workspaces=_OTHER_ORG)
    async with running_service(runtime, api) as service:
        monkeypatch.setattr(service.turns, "reprovision", lambda: reprovisions.append(TENANT))
        await post_activity(service, _installation("add"))
        await post_activity(service, _installation("add", team="19:second@thread.tacv2"))
        await post_activity(
            service,
            make_channel_activity(text="<at>daimon</at> hi", tenant_id=ENTRA_TENANT_ID),
        )
    assert api.activity_requests == [], "nothing is sent: no welcome, no DENIED card, no reply"
    assert alerts == [], "no ops alert"
    async with factory() as session:
        assert await list_teams_installations(session, tenant_id=TENANT) == []
    assert reprovisions == []


async def test_an_archived_organisation_that_is_not_listed_gets_no_row_alert_or_welcome(
    db_committing_engine: AsyncEngine,
    teams_api_fake: TeamsApiFake,
    ops_alerts: list[str],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    factory = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    await set_provision_status(factory, tenant_id=TENANT, archive=True)
    await _refused_sees_nothing(factory, teams_api_fake, ops_alerts, monkeypatch)
    assert await _archived(factory), "and the archive stays"


async def test_an_organisation_with_no_workspace_row_that_is_not_listed_gets_nothing(
    db_committing_engine: AsyncEngine,
    teams_api_fake: TeamsApiFake,
    ops_alerts: list[str],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    factory = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    async with factory.begin() as session:
        await session.execute(text("DELETE FROM tenants WHERE id = :id"), {"id": TENANT})
    await _refused_sees_nothing(factory, teams_api_fake, ops_alerts, monkeypatch)
    async with factory() as session:
        assert await get_tenant(session, TENANT) is None


async def test_a_failed_read_of_an_unlisted_organisation_sends_no_welcome_and_no_alert(
    db_committing_engine: AsyncEngine,
    teams_api_fake: TeamsApiFake,
    ops_alerts: list[str],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    factory = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    await set_provision_status(factory, tenant_id=TENANT, archive=True)

    async def unreadable(*_a: object, **_k: object) -> None:
        raise OperationalError("select", {}, ConnectionError("pool gone"))

    # patch-ok: a database that cannot be read is a failure only a stand-in can cause.
    monkeypatch.setattr(adapter_installations, "get_tenant_liveness", unreadable)
    runtime = build_teams_runtime(factory, allowed_workspaces=_OTHER_ORG)
    async with running_service(runtime, teams_api_fake) as service:
        await post_activity(service, _installation("add"))
        await post_activity(
            service, make_channel_activity(text="<at>daimon</at> hi", tenant_id=ENTRA_TENANT_ID)
        )
    assert teams_api_fake.activity_requests == []
    assert ops_alerts == []


async def test_a_retire_reaches_the_next_message_without_waiting_for_the_minute(
    db_committing_engine: AsyncEngine,
    teams_api_fake: TeamsApiFake,
    ops_alerts: list[str],
) -> None:
    factory = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    runtime = build_teams_runtime(factory, allowed_workspaces=_OTHER_ORG)
    async with running_service(runtime, teams_api_fake) as service:
        await post_activity(service, _installation("add"))  # live, unlisted: welcomed as before
        assert len(teams_api_fake.activity_requests) == 1
        await set_provision_status(factory, tenant_id=TENANT, archive=True)
        await post_activity(
            service, make_channel_activity(text="<at>daimon</at> hi", tenant_id=ENTRA_TENANT_ID)
        )
    assert len(teams_api_fake.activity_requests) == 1, "the second message is not answered"
    assert await _archived(factory), "and the archive stays"


@pytest.mark.parametrize("read_fails", [False, True], ids=["archived", "read-fails"])
async def test_a_removal_from_a_refused_organisation_cleans_up_and_changes_no_clock(
    db_committing_engine: AsyncEngine,
    teams_api_fake: TeamsApiFake,
    monkeypatch: pytest.MonkeyPatch,
    read_fails: bool,
) -> None:
    factory = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    runtime = build_teams_runtime(factory, allowed_workspaces=_OTHER_ORG)
    async with running_service(runtime, teams_api_fake) as service:
        await post_activity(service, _installation("add"))
        await post_activity(service, _installation("add", team="19:second@thread.tacv2"))
        await set_provision_status(factory, tenant_id=TENANT, archive=True)
        async with factory.begin() as session:
            await session.execute(
                text("UPDATE tenants SET retired_at = now() WHERE id = :id"), {"id": TENANT}
            )
            before = await get_tenant(session, TENANT)
        if read_fails:

            async def unreadable(*_a: object, **_k: object) -> None:
                raise OperationalError("select", {}, ConnectionError("pool gone"))

            # patch-ok: a database that cannot be read is a failure only a stand-in can cause.
            monkeypatch.setattr(adapter_installations, "get_tenant_liveness", unreadable)
        await post_activity(service, _installation("remove"))
        await post_activity(service, _installation("remove", team="19:second@thread.tacv2"))
    async with factory() as session:
        assert await list_teams_installations(session, tenant_id=TENANT) == []
        after = await get_tenant(session, TENANT)
    assert before is not None and after is not None
    assert (after.archived_at, after.retired_at) == (before.archived_at, before.retired_at)


async def test_a_live_organisation_that_is_not_listed_is_welcomed_and_recorded_as_before(
    db_committing_engine: AsyncEngine,
    teams_api_fake: TeamsApiFake,
    ops_alerts: list[str],
) -> None:
    factory = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    runtime = build_teams_runtime(factory, allowed_workspaces=_OTHER_ORG)
    async with running_service(runtime, teams_api_fake) as service:
        await post_activity(service, _installation("add"))
    assert len(teams_api_fake.activity_requests) == 1
    assert ops_alerts == [f"install:teams:{TEAM}"]
    assert await _row(factory) is not None


async def test_activity_from_an_organisation_that_is_not_listed_does_not_bring_back_its_archive(
    db_committing_engine: AsyncEngine,
    teams_api_fake: TeamsApiFake,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    db_session_factory = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    reprovisions: list[uuid.UUID] = []
    runtime = build_teams_runtime(db_session_factory, allowed_workspaces=_OTHER_ORG)
    async with running_service(runtime, teams_api_fake) as service:
        monkeypatch.setattr(service.turns, "reprovision", lambda: reprovisions.append(TENANT))
        await post_activity(service, _installation("add"))
        await post_activity(service, _installation("remove"))
        assert await _archived(db_session_factory)
        await post_activity(service, _installation("add"))
        await post_activity(service, _installation("add"))
    assert await _archived(db_session_factory), "an install must not clear the archive"
    assert reprovisions == []
