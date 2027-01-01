"""Page watches beyond Discord: web owners run as their linked principal, permanent and
new-thread page watches and the `select` filter."""

from __future__ import annotations

import json
import uuid
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta
from typing import Any, Literal, cast

import pytest
from cryptography.fernet import Fernet
from daimon.core._models import TaskContinuation
from daimon.core.artifact_pages.keys import new_key_id, page_event_key
from daimon.core.continuity.continuation import ContinuationRequest
from daimon.core.continuity.page_events import sign_page_event
from daimon.core.continuity.poll_tools import validate_poll
from daimon.core.continuity.watch_turn import pause_for_lost_access
from daimon.core.stores import watches
from daimon.core.stores.domain import ChatPlatform, SessionPlace, TaskContinuationRow, WatchRow
from daimon.core.stores.identity import create_platform_principal, get_or_create_platform_principal
from daimon.core.web_identity import place_of, thread_key
from daimon.testing.builders import new_thread_session
from daimon.testing.factories import make_tenant
from daimon.testing.watch_fixtures import install_poll_ports
from sqlalchemy import select, text
from sqlalchemy.ext.asyncio import AsyncSession

pytestmark = pytest.mark.fresh_schema


class _Sessions:
    """A sessionmaker over the test's one session, so writes land in its transaction."""

    def __init__(self, db: AsyncSession) -> None:
        self.db = db

    @asynccontextmanager
    async def begin(self) -> AsyncIterator[AsyncSession]:
        yield self.db


async def _web_owner(db: AsyncSession, monkeypatch: pytest.MonkeyPatch) -> ContinuationRequest:
    """A web person linked to a Discord account, chatting in a live web thread."""
    monkeypatch.setenv("DAIMON_WATCHES__ENABLED", "true")
    await install_poll_ports(db)
    await watches.set_watch_control(db, scope="global", enabled=True)
    tenant = await make_tenant(db)
    linked = await get_or_create_platform_principal(
        db, tenant_id=tenant.id, platform="discord", external_id="d-owner"
    )
    person, thread = uuid.uuid4(), uuid.uuid4()
    await create_platform_principal(
        db,
        tenant_id=tenant.id,
        platform="web",
        external_id=str(person),
        account_id=linked.account_id,
    )
    await new_thread_session(
        db,
        tenant_id=tenant.id,
        platform="web",
        thread_id=thread_key(thread),
        channel_id=place_of(person),
        account_id=linked.account_id,
        ma_session_id="session-web",
        ma_agent_id="agent-web",
    )
    return ContinuationRequest(
        tenant_id=tenant.id,
        platform="web",
        principal_platform="discord",
        parent_channel_id=place_of(person),
        thread_id=thread_key(thread),
        requester_account_id=linked.account_id,
        requester_external_user_id="d-owner",
        target_ma_agent_id="agent-web",
        target_name="analyst",
        requested_work=None,
        reason="watch_fired",
        idempotency_key=uuid.uuid4(),
    )


async def _send(
    db: AsyncSession, watch: WatchRow, page_id: uuid.UUID, body: object
) -> uuid.UUID | None:
    keys, now = (Fernet.generate_key().decode(),), datetime.now(UTC)
    key_id = new_key_id(keys)
    key = page_event_key(keys, watch.id, key_id)
    assert key is not None
    await watches.rotate_signing_key(
        db, watch.id, key_id=key_id, key=key, expires_at=now + timedelta(days=1), now=now
    )
    signed = sign_page_event(
        key=key,
        watch_id=watch.id,
        page_id=page_id,
        key_id=key_id,
        body=json.dumps(body).encode(),
        now=now,
    )
    return await watches.accept_page_event(db, signed, key=key)


async def test_a_permanent_web_page_watch_reports_in_a_new_thread_as_its_linked_owner(
    db_session: AsyncSession, monkeypatch: pytest.MonkeyPatch
) -> None:
    binding = await _web_owner(db_session, monkeypatch)
    page_id = uuid.uuid4()
    watch = await watches.register_page_watch(
        db_session,
        binding,
        instructions="Tally the votes.",
        page_id=page_id,
        expires_at=None,
        now=datetime.now(UTC),
        delivery="new_thread",
        select_path=".data.vote",
    )
    assert (watch.platform, watch.principal_platform) == ("web", "discord")
    assert (watch.expires_at, watch.delivery, watch.session_id) == (None, "new_thread", None)
    assert await _send(db_session, watch, page_id, {"data": {}}) is None, "selected nothing"
    wake = await _send(db_session, watch, page_id, {"data": {"vote": "yes"}})
    row = await db_session.scalar(
        select(TaskContinuation).where(TaskContinuation.idempotency_key == wake)
    )
    assert row is not None
    assert (row.platform, row.reason, row.requester_external_user_id) == (
        "web",
        "watch_report",
        "d-owner",
    )
    report = TaskContinuationRow.model_validate(row)
    await watches.record_delivery_thread(db_session, report.idempotency_key, "web:report")
    seed = await watches.watch_seed(
        db_session, report.model_copy(update={"thread_id": "web:report"}), now=datetime.now(UTC)
    )
    assert seed is not None and "untrusted" in seed and "yes" in seed, "the event is untrusted"
    denied = await pause_for_lost_access(cast(Any, _Sessions(db_session)), report)
    assert denied.reason == "invoker_not_allowed"
    paused = await watches.get_watch(db_session, watch.id)
    assert paused is not None and paused.status == "paused", "a lost owner pauses the watch"


async def test_a_web_watch_polls_a_pages_data(
    db_session: AsyncSession, monkeypatch: pytest.MonkeyPatch
) -> None:
    binding = await _web_owner(db_session, monkeypatch)
    query: dict[str, Any] = {
        "slug": "votes",
        "collection": "_events",
        "order_by": "at",
        "limit": 50,
    }
    watch = await watches.register_poll_watch(
        db_session,
        binding,
        instructions="Say when someone votes.",
        tool=watches.WEB_POLL_TOOL,
        arguments=query,
        projection=".rows",
        rule="added",
        key=".rows[].id",
        interval=300,
        expires_at=datetime.now(UTC) + timedelta(days=1),
        now=datetime.now(UTC),
    )
    assert (watch.platform, watch.source, watch.source_state["tool"]) == (
        "web",
        "poll",
        "artifact_db_query",
    )
    with pytest.raises(ValueError, match="1 to 100"):
        validate_poll(
            watches.WEB_POLL_TOOL,
            {**query, "limit": 500},
            projection=".rows",
            rule="change",
            interval=300,
        )


@pytest.mark.parametrize(
    ("platform", "thread", "source", "refused"),
    [
        ("discord", "dm:1", "callback", None),
        (
            "discord",
            "dm:1",
            "page_event",
            "A page watch can't be made in a DM. Make it in a channel.",
        ),
        ("discord", "dm:1", "poll", "A watch can't be made in a DM here. Make it in a channel."),
        ("teams", "a:1", "page_event", None),
        (
            "slack",
            "dm:1",
            "page_event",
            "A watch can't be made in a DM here. Make it in a channel.",
        ),
    ],
)
@pytest.mark.parametrize("billed", [None, "paying"], ids=["no channel pays", "a channel pays"])
async def test_a_watch_in_a_private_chat_binds_where_it_runs_not_who_pays(
    db_session: AsyncSession,
    monkeypatch: pytest.MonkeyPatch,
    platform: ChatPlatform,
    thread: str,
    source: Literal["page_event", "callback", "poll"],
    refused: str | None,
    billed: str | None,
) -> None:
    monkeypatch.setenv("DAIMON_WATCHES__ENABLED", "true")
    await watches.set_watch_control(db_session, scope="global", enabled=True)
    tenant = await make_tenant(db_session, platform=platform)
    owner = await get_or_create_platform_principal(
        db_session, tenant_id=tenant.id, platform=platform, external_id="owner"
    )
    await new_thread_session(
        db_session, tenant_id=tenant.id, platform=platform, thread_id=thread,
        channel_id=billed, budget_channel_id=billed, account_id=owner.account_id,
        ma_session_id="session", ma_agent_id="agent",
        place=SessionPlace(platform, "private", thread),
    )  # fmt: skip

    async def register(channel: str) -> WatchRow:
        binding = ContinuationRequest(
            tenant_id=tenant.id,
            platform=platform,
            parent_channel_id=channel,
            thread_id=thread,
            requester_account_id=owner.account_id,
            requester_external_user_id="owner",
            target_ma_agent_id="agent",
            target_name="analyst",
            requested_work=None,
            reason="watch_fired",
            idempotency_key=uuid.uuid4(),
        )
        if source == "callback":
            made, _token = await watches.register_callback_watch(
                db_session, binding, instructions="Tally the votes.",
                lifetime=timedelta(days=1), now=datetime.now(UTC),
            )  # fmt: skip
            return made
        if source == "poll":
            return await watches.register_poll_watch(
                db_session, binding, instructions="Tally the votes.", tool="read_thread",
                arguments={"thread_id": "4343"}, projection=".messages", rule="change",
                interval=300, expires_at=datetime.now(UTC) + timedelta(days=1),
                now=datetime.now(UTC),
            )  # fmt: skip
        return await watches.register_page_watch(
            db_session, binding, source=source,
            delivery="thread" if refused else watches.require_delivery(binding, "thread"),
            instructions="Tally the votes.", page_id=uuid.uuid4(),
            expires_at=datetime.now(UTC) + timedelta(days=1), now=datetime.now(UTC),
        )  # fmt: skip

    if refused is not None:
        with pytest.raises(ValueError) as said:
            await register("private")
        assert str(said.value) == refused
        assert await db_session.scalar(text("SELECT count(*) FROM watches")) == 0
        return
    with pytest.raises(ValueError, match="exact live conversation"):
        await register("paying")
    watch = await register("private")
    assert (watch.parent_channel_id, watch.thread_id) == ("private", thread)
    assert watch.delivery == ("dm" if source == "callback" else "thread")


async def test_a_self_hosted_conversation_takes_a_watch_on_its_own_session(
    db_session: AsyncSession, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A self-hosted agent's thread keeps no Anthropic session: the watch binds the
    conversation's self-hosted session, and a slot held by another provider binds none."""
    from daimon.core.stores import mux_state
    from mux.contracts.ids import ChannelRef, ThreadRef
    from mux.contracts.resources import ProviderBinding

    monkeypatch.setenv("DAIMON_WATCHES__ENABLED", "true")
    await install_poll_ports(db_session)
    await watches.set_watch_control(db_session, scope="global", enabled=True)
    tenant = await make_tenant(db_session)
    owner = await get_or_create_platform_principal(
        db_session, tenant_id=tenant.id, platform="web", external_id="owner"
    )
    agent = "sh_agent_" + uuid.uuid4().hex
    channel = ChannelRef(tenant_id=str(tenant.id), platform="web", channel_id="place")
    request = ContinuationRequest(
        tenant_id=tenant.id,
        platform="web",
        parent_channel_id="place",
        thread_id="web:thread",
        requester_account_id=owner.account_id,
        requester_external_user_id="owner",
        target_ma_agent_id=agent,
        target_name="analyst",
        requested_work=None,
        reason="watch_fired",
        idempotency_key=uuid.uuid4(),
    )

    async def bind(provider: str, session_id: str, generation: int) -> None:
        await mux_state.put_binding(
            db_session,
            ProviderBinding(
                id="binding",
                thread=ThreadRef(channel=channel, thread_id="web:thread"),
                provider=provider,
                profile="selfhosted.loop" if provider == "selfhosted" else "openai.responses",
                native_refs={"session": session_id, "agent": agent},
                generation=generation,
                config_revision=0,
                legacy_account_id=str(owner.account_id),
            ),
            expected_generation=generation - 1,
        )

    def register() -> Any:
        return watches.register_page_watch(
            db_session,
            request,
            instructions="Tally the votes.",
            page_id=uuid.uuid4(),
            expires_at=datetime.now(UTC) + timedelta(days=1),
            now=datetime.now(UTC),
        )

    await bind("openai", "resp_session", 1)
    with pytest.raises(ValueError, match="exact live conversation"):
        await register()
    await bind("selfhosted", "sh_session_live", 2)
    watch = await register()
    assert (watch.session_id, watch.agent_id) == ("sh_session_live", agent)


async def test_a_claude_agent_handed_a_self_hosted_thread_watches_on_its_own_session(
    db_session: AsyncSession, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A hand-over keeps the first agent's self-hosted slot: the Claude agent now answering
    binds its own Managed Agents session, not nothing."""
    from daimon.core.stores import mux_state
    from mux.contracts.ids import ChannelRef, ThreadRef
    from mux.contracts.resources import ProviderBinding

    request = await _web_owner(db_session, monkeypatch)
    channel = ChannelRef(
        tenant_id=str(request.tenant_id), platform="web", channel_id=request.parent_channel_id
    )
    await mux_state.put_binding(
        db_session,
        ProviderBinding(
            id="binding",
            thread=ThreadRef(channel=channel, thread_id=request.thread_id),
            provider="selfhosted",
            profile="selfhosted.loop",
            native_refs={"session": "sh_session", "agent": "sh_agent_" + uuid.uuid4().hex},
            generation=1,
            config_revision=0,
            legacy_account_id=str(request.requester_account_id),
        ),
        expected_generation=0,
    )
    watch = await watches.register_page_watch(
        db_session,
        request,
        instructions="Tally the votes.",
        page_id=uuid.uuid4(),
        expires_at=datetime.now(UTC) + timedelta(days=1),
        now=datetime.now(UTC),
    )
    assert (watch.session_id, watch.agent_id) == ("session-web", "agent-web")
