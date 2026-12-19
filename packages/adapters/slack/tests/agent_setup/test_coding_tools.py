"""Tests for the Details view's "Use from your coding tools" flow.

What matters here is what the click produces and what it refuses: a token
shown exactly once and never written to a log line, a member's click that
mints nothing, a revoke that only its minter can run, and a deployment that
cannot mint saying so instead of failing quietly.
"""

from __future__ import annotations

import json
import re
import uuid
from datetime import UTC, datetime, timedelta
from typing import Any
from unittest.mock import MagicMock

import httpx
import jwt as pyjwt
import pytest
import structlog.testing
import yarl
from aioresponses import aioresponses as AioResponsesMock
from daimon.adapters.slack.admin import WorkspaceWebClient, resolve_is_admin
from daimon.adapters.slack.agent_setup.coding_tools import (
    NEEDS_ADMIN_MESSAGE,
    NOT_CONFIGURED_MESSAGE,
    TOKEN_REVOKED_MESSAGE,
    handle_coding_tools_click,
    handle_revoke_token_click,
    render_coding_tools_message,
)
from daimon.adapters.slack.agent_setup.panel_views import ACTION_REVOKE_TOKEN
from daimon.adapters.slack.blockkit import ERROR_COLOR, notice_update_fields
from daimon.adapters.slack.runtime import SlackRuntime
from daimon.core.access_policy import TenantAccessPolicy
from daimon.core.admin_actions import DelegatedAction
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.mcp_auth import mint_agent_mcp_token
from daimon.core.scope import DeploymentDefault
from daimon.core.stores.access_policy import set_access_policy
from daimon.core.stores.agent_owners import set_owner
from daimon.core.stores.daimon_admins import change_grant
from daimon.core.stores.identity import get_or_create_platform_principal
from daimon.core.stores.mcp_tokens import get_mcp_token, list_mcp_tokens
from daimon.core.stores.security_audit import list_events
from daimon.testing.factories import make_tenant
from daimon.testing.ma_models import ma_agent
from daimon.testing.slack_notices import shown_text
from daimon.testing.turn_fakes import deps_for
from mux.testing.drivers.anthropic.ma import MARouter, build_fake_anthropic
from pydantic import SecretStr
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

_TEAM_ID = "T_CODING_TOOLS"
_USER_ID = "U_CODING_TOOLS"
_CHANNEL_ID = "C_CODING_TOOLS"
_AGENT_NAME = "analyst"
_MA_AGENT_ID = f"agent_{'c' * 24}"
_PUBLIC_URL = "https://daimon.test/mcp"
_RESPONSE_URL = "https://hooks.slack.test/actions/response"

_SLACK_API_BASE = "https://slack.com/api"
_USERS_INFO_PATTERN = re.compile(r"https://slack\.com/api/users\.info.*")
_EPHEMERAL_KEY = ("POST", yarl.URL(f"{_SLACK_API_BASE}/chat.postEphemeral"))


def _users_info_payload(*, is_admin: bool, user_id: str = _USER_ID) -> dict[str, Any]:
    return {
        "ok": True,
        "user": {
            "id": user_id,
            "team_id": _TEAM_ID,
            "deleted": False,
            "is_bot": False,
            "name": "admin" if is_admin else "member",
            "is_admin": is_admin,
            "is_owner": False,
            "is_primary_owner": False,
        },
    }


class _RecordingHttpClient:
    """Stands in for the runtime's httpx client on the response_url path."""

    def __init__(self) -> None:
        self.posts: list[tuple[str, dict[str, Any]]] = []

    async def post(self, url: str, *, json: dict[str, Any]) -> httpx.Response:
        self.posts.append((url, json))
        return httpx.Response(200, text="ok")


def _build_runtime(
    db_factory: async_sessionmaker[AsyncSession],
    *,
    tenant_id: uuid.UUID,
    configured: bool = True,
    http_client: Any = None,
) -> SlackRuntime:
    router = MARouter()
    agent = ma_agent(id=_MA_AGENT_ID, name=_AGENT_NAME, tenant_id=tenant_id)
    router.add_agent_list(agent)
    router.add_agent(agent)
    settings = MagicMock()
    settings.mcp.public_url = _PUBLIC_URL if configured else None
    settings.mcp.jwt_secret = SecretStr("jwt-secret") if configured else None
    return SlackRuntime(
        settings=settings,
        anthropic=build_fake_anthropic(router.dispatch),
        sessionmaker=db_factory,
        billing_config=None,
        http_client=http_client or MagicMock(spec=httpx.AsyncClient),
        resolver_cache=MagicMock(),  # pyright: ignore[reportArgumentType]  # stub, turn path not exercised
        turn_deps=deps_for(),
        deployment_default=DeploymentDefault(),
    )


def _ephemerals(mock: AioResponsesMock) -> list[dict[str, Any]]:
    return [dict(kwargs.get("json") or {}) for _, kwargs in mock.requests.get(_EPHEMERAL_KEY, [])]


def test_render_coding_tools_message_carries_both_artifacts_and_a_revoke_button() -> None:
    """One tap copies the CLI line; another copies the `.mcp.json` block."""
    text, blocks = render_coding_tools_message(
        agent_name=_AGENT_NAME, public_url=_PUBLIC_URL, jwt="jwt-value", jti=uuid.uuid4()
    )

    rendered = "\n".join(
        str(block.get("text", {}).get("text", "")) for block in blocks if block["type"] == "section"
    )
    assert f'claude mcp add --transport http "daimon-{_AGENT_NAME}"' in rendered, (
        "the one-liner names the agent-scoped server"
    )
    assert "Authorization: Bearer jwt-value" in rendered, "the header carries the minted token"
    assert ACTION_REVOKE_TOKEN in json.dumps(blocks), (
        "the token can be revoked from where it is shown"
    )
    assert "jwt-value" not in text, (
        "the notification preview must not leak the token outside the message body"
    )


@pytest.mark.parametrize("channel_id", [None, "C0BOUND"])
def test_coding_tools_message_is_a_title_then_lines_a_blank_line_apart(
    channel_id: str | None,
) -> None:
    _text, blocks = render_coding_tools_message(
        agent_name=_AGENT_NAME,
        public_url=_PUBLIC_URL,
        jwt="jwt-value",
        jti=uuid.uuid4(),
        channel_id=channel_id,
    )
    title, body = (block["text"]["text"] for block in blocks[:2])
    assert title == f"*Use {_AGENT_NAME} from your coding tools*"
    lines = ["Copy this now: the key is shown only once. It acts as you."]
    if channel_id is not None:
        lines.append(f"It runs in <#{channel_id}>, with that channel's rules and budget.")
    assert body == "\n\n".join(lines), "the channel line only for a channel-bound token"


async def test_coding_tools_click_posts_the_one_liner_and_never_logs_the_token(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """An admin's click mints once, shows the token once, and logs only its jti."""
    tenant = await make_tenant(db_session, platform="slack", workspace_id=_TEAM_ID)
    await db_session.commit()
    runtime = _build_runtime(db_session_factory, tenant_id=tenant.id)

    with AioResponsesMock() as mock:
        mock.get(_USERS_INFO_PATTERN, payload=_users_info_payload(is_admin=True), repeat=True)  # pyright: ignore[reportUnknownMemberType]
        mock.post(f"{_SLACK_API_BASE}/chat.postEphemeral", payload={"ok": True}, repeat=True)  # pyright: ignore[reportUnknownMemberType]
        with structlog.testing.capture_logs() as logs:
            await handle_coding_tools_click(
                runtime,
                WorkspaceWebClient(token="xoxb-test").bind_workspace(runtime, _TEAM_ID),
                team_id=_TEAM_ID,
                tenant_id=tenant.id,
                agent_name=_AGENT_NAME,
                channel_id=_CHANNEL_ID,
                user_id=_USER_ID,
                trigger_id="TRIG",
            )

        posted = _ephemerals(mock)

    assert len(posted) == 1, "one click, one ephemeral"
    rendered = json.dumps(posted[0]["blocks"])
    assert "claude mcp add --transport http" in rendered, "the copyable one-liner is the payload"
    assert ACTION_REVOKE_TOKEN in rendered, "the revoke button travels with the token"

    token = rendered.split("Authorization: Bearer ")[1].split("\\")[0].split(" ")[0]
    assert token, "the message carries a signed token"
    assert token not in json.dumps(logs), "the token value must never reach a log line"
    assert any(entry.get("event") == "slack.coding_tools.minted" for entry in logs), (
        "the mint is recorded by its jti"
    )


@pytest.mark.parametrize("delegated", [False, True])
async def test_coding_tools_click_by_a_member_refuses_and_mints_nothing(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    delegated: bool,
) -> None:
    """The button is visible to everyone; live platform authority decides the mint."""
    tenant = await make_tenant(db_session, platform="slack", workspace_id=_TEAM_ID)
    if delegated:
        await change_grant(
            db_session,
            tenant_id=tenant.id,
            platform="slack",
            subject_kind="user",
            subject_id=_USER_ID,
            actor_user_id="owner",
            is_platform_admin=True,
        )
    await set_access_policy(
        db_session,
        tenant_id=tenant.id,
        policy=TenantAccessPolicy(sealed_channel_ids=(_CHANNEL_ID,)),
    )
    await db_session.commit()
    runtime = _build_runtime(db_session_factory, tenant_id=tenant.id)

    with AioResponsesMock() as mock:
        mock.get(_USERS_INFO_PATTERN, payload=_users_info_payload(is_admin=False), repeat=True)  # pyright: ignore[reportUnknownMemberType]
        mock.post(f"{_SLACK_API_BASE}/chat.postEphemeral", payload={"ok": True}, repeat=True)  # pyright: ignore[reportUnknownMemberType]
        client = WorkspaceWebClient(token="xoxb-test").bind_workspace(runtime, _TEAM_ID)
        assert (
            await resolve_is_admin(client, user_id=_USER_ID, action=DelegatedAction.TOOL_RULES)
            is delegated
        )
        await handle_coding_tools_click(
            runtime,
            client,
            team_id=_TEAM_ID,
            tenant_id=tenant.id,
            agent_name=_AGENT_NAME,
            channel_id=_CHANNEL_ID,
            user_id=_USER_ID,
            trigger_id="TRIG",
        )
        posted = _ephemerals(mock)

    assert await list_mcp_tokens(db_session, now=datetime.now(UTC), tenant_id=tenant.id) == []
    assert len(posted) == 1, "a refused click is explained, never silent"
    assert shown_text(posted[0]) == NEEDS_ADMIN_MESSAGE, "the refusal names the way round it"
    assert posted[0]["attachments"][0]["color"] == ERROR_COLOR, "a refusal is a red card"
    assert "Bearer" not in json.dumps(posted[0]), "a refused click mints nothing"
    expected = [("daimon_admins", "allowed")] if delegated else []
    assert await _audited(db_session_factory, tenant.id) == expected + [
        ("panel:coding_token_mint", "denied")
    ], "the grant and the mint refusal are audited"


async def test_coding_tools_click_when_unconfigured_posts_a_note(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """Without an MCP URL and signing key there is nothing to hand out."""
    tenant = await make_tenant(db_session, platform="slack", workspace_id=_TEAM_ID)
    await db_session.commit()
    runtime = _build_runtime(db_session_factory, tenant_id=tenant.id, configured=False)

    with AioResponsesMock() as mock:
        mock.get(_USERS_INFO_PATTERN, payload=_users_info_payload(is_admin=True), repeat=True)  # pyright: ignore[reportUnknownMemberType]
        mock.post(f"{_SLACK_API_BASE}/chat.postEphemeral", payload={"ok": True}, repeat=True)  # pyright: ignore[reportUnknownMemberType]
        await handle_coding_tools_click(
            runtime,
            WorkspaceWebClient(token="xoxb-test").bind_workspace(runtime, _TEAM_ID),
            team_id=_TEAM_ID,
            tenant_id=tenant.id,
            agent_name=_AGENT_NAME,
            channel_id=_CHANNEL_ID,
            user_id=_USER_ID,
            trigger_id="TRIG",
        )
        posted = _ephemerals(mock)

    assert [shown_text(entry) for entry in posted] == [NOT_CONFIGURED_MESSAGE], (
        "an unconfigured deployment says so, once"
    )


async def _audited(
    db_factory: async_sessionmaker[AsyncSession], tenant_id: uuid.UUID
) -> list[tuple[str, str]]:
    async with db_factory() as session:
        rows = await list_events(session, tenant_id=tenant_id)
    return [(row.tool_name, row.outcome) for row in rows]


async def _mint_for(
    db_factory: async_sessionmaker[AsyncSession], *, tenant_id: uuid.UUID, user_id: str
) -> uuid.UUID:
    """Mint a token as `user_id` and return its jti."""
    async with db_factory() as session, session.begin():
        principal = await get_or_create_platform_principal(
            session, platform="slack", external_id=user_id, tenant_id=tenant_id
        )
        account_id = principal.account_id
    async with db_factory() as session, session.begin():
        token = await mint_agent_mcp_token(
            session,
            account_id=account_id,
            tenant_id=tenant_id,
            agent_id=derive_agent_uuid(tenant_id=tenant_id, ma_agent_id=_MA_AGENT_ID),
            label=_AGENT_NAME,
            secret=b"jwt-secret",
            now=datetime.now(UTC),
        )
    import jwt as pyjwt

    claims: dict[str, Any] = pyjwt.decode(token, options={"verify_signature": False})
    return uuid.UUID(str(claims["jti"]))


async def test_revoke_replaces_the_original_message_and_kills_the_token(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """Revoking answers on the message the button lives on, and the row is dead."""
    tenant = await make_tenant(db_session, platform="slack", workspace_id=_TEAM_ID)
    await db_session.commit()
    jti = await _mint_for(db_session_factory, tenant_id=tenant.id, user_id=_USER_ID)
    http_client = _RecordingHttpClient()
    runtime = _build_runtime(db_session_factory, tenant_id=tenant.id, http_client=http_client)

    await handle_revoke_token_click(
        runtime,
        WorkspaceWebClient(token="xoxb-test").bind_workspace(runtime, _TEAM_ID),
        tenant_id=tenant.id,
        jti=jti,
        user_id=_USER_ID,
        response_url=_RESPONSE_URL,
    )

    assert http_client.posts == [
        (
            _RESPONSE_URL,
            {"replace_original": True, **notice_update_fields(TOKEN_REVOKED_MESSAGE, neutral=True)},
        )
    ], "the revoked token's message is replaced where it stands, as a neutral card"
    async with db_session_factory() as session:
        row = await get_mcp_token(session, jti=jti)
    assert row is not None and row.revoked_at is not None, "the registry row is revoked"
    assert await _audited(db_session_factory, tenant.id) == [
        ("panel:coding_token_revoke", "allowed")
    ], "the revoke is audited"


async def test_revoke_by_someone_other_than_the_minter_is_refused(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """Only the account that minted a token can revoke it."""
    tenant = await make_tenant(db_session, platform="slack", workspace_id=_TEAM_ID)
    await db_session.commit()
    jti = await _mint_for(db_session_factory, tenant_id=tenant.id, user_id="U_MINTER")
    http_client = _RecordingHttpClient()
    runtime = _build_runtime(db_session_factory, tenant_id=tenant.id, http_client=http_client)

    await handle_revoke_token_click(
        runtime,
        WorkspaceWebClient(token="xoxb-test").bind_workspace(runtime, _TEAM_ID),
        tenant_id=tenant.id,
        jti=jti,
        user_id="U_SOMEONE_ELSE",
        response_url=_RESPONSE_URL,
    )

    assert len(http_client.posts) == 1, "the refused click is answered"
    _url, body = http_client.posts[0]
    assert body["replace_original"] is False, "someone else's message is not replaced"
    assert "minted" in shown_text(body), "the refusal says who may revoke"
    assert body["attachments"][0]["color"] == ERROR_COLOR, "a refusal is a red card"
    async with db_session_factory() as session:
        row = await get_mcp_token(session, jti=jti)
    assert row is not None and row.revoked_at is None, "the token is still live"
    assert await _audited(db_session_factory, tenant.id) == [
        ("panel:coding_token_revoke", "denied")
    ], "the refused revoke is audited"


async def test_coding_button_refuses_the_same_owners_personal_key(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    from datetime import timedelta

    from daimon.core.stores.mcp_tokens import create_mcp_token_row

    tenant = await make_tenant(db_session, platform="slack", workspace_id=_TEAM_ID)
    await db_session.commit()
    jti = uuid.uuid4()
    now = datetime.now(UTC)
    async with db_session_factory.begin() as db:
        principal = await get_or_create_platform_principal(
            db, platform="slack", external_id=_USER_ID, tenant_id=tenant.id
        )
        await create_mcp_token_row(
            db,
            jti=jti,
            account_id=principal.account_id,
            tenant_id=tenant.id,
            agent_id=None,
            kind="cli",
            purpose="internal",
            label="company-data-read",
            created_at=now,
            expires_at=now + timedelta(days=30),
        )
    http_client = _RecordingHttpClient()
    runtime = _build_runtime(db_session_factory, tenant_id=tenant.id, http_client=http_client)

    await handle_revoke_token_click(
        runtime,
        WorkspaceWebClient(token="xoxb-test").bind_workspace(runtime, _TEAM_ID),
        tenant_id=tenant.id,
        jti=jti,
        user_id=_USER_ID,
        response_url=_RESPONSE_URL,
    )

    assert len(http_client.posts) == 1, "the refused click is answered"
    _url, body = http_client.posts[0]
    assert body["replace_original"] is False, "someone else's message is not replaced"
    assert "Only the person who minted this token can revoke it." in shown_text(body)
    assert body["attachments"][0]["color"] == ERROR_COLOR, "a refusal is a red card"
    async with db_session_factory() as session:
        row = await get_mcp_token(session, jti=jti)
    assert row is not None and row.revoked_at is None, "the token is still live"
    assert await _audited(db_session_factory, tenant.id) == [
        ("panel:coding_token_revoke", "denied")
    ], "the refused revoke is audited"


@pytest.mark.parametrize(
    ("policy", "bound"),
    [
        (TenantAccessPolicy(sealed_channel_ids=(_CHANNEL_ID,)), _CHANNEL_ID),
        (TenantAccessPolicy(agent_channel_pins={_AGENT_NAME: (_CHANNEL_ID,)}), _CHANNEL_ID),
        (TenantAccessPolicy(), None),
    ],
    ids=["sealed", "pinned-here", "open"],
)
async def test_coding_tools_click_binds_a_token_minted_in_a_sealed_or_pinned_channel(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    policy: TenantAccessPolicy,
    bound: str | None,
) -> None:
    tenant = await make_tenant(db_session, platform="slack", workspace_id=_TEAM_ID)
    await set_access_policy(db_session, tenant_id=tenant.id, policy=policy)
    await db_session.commit()
    runtime = _build_runtime(db_session_factory, tenant_id=tenant.id)

    with AioResponsesMock() as mock:
        mock.get(_USERS_INFO_PATTERN, payload=_users_info_payload(is_admin=True), repeat=True)  # pyright: ignore[reportUnknownMemberType]
        mock.post(f"{_SLACK_API_BASE}/chat.postEphemeral", payload={"ok": True}, repeat=True)  # pyright: ignore[reportUnknownMemberType]
        await handle_coding_tools_click(
            runtime,
            WorkspaceWebClient(token="xoxb-test").bind_workspace(runtime, _TEAM_ID),
            team_id=_TEAM_ID,
            tenant_id=tenant.id,
            agent_name=_AGENT_NAME,
            channel_id=_CHANNEL_ID,
            user_id=_USER_ID,
            trigger_id="TRIG",
        )
        posted = _ephemerals(mock)

    rendered = json.dumps(posted[0]["blocks"])
    token = rendered.split("Authorization: Bearer ")[1].split("\\")[0].split(" ")[0]
    claims = pyjwt.decode(token, "jwt-secret", algorithms=["HS256"])
    row = await get_mcp_token(db_session, jti=uuid.UUID(claims["jti"]))
    assert row is not None
    assert (row.platform, row.channel_id) == (("slack", bound) if bound else (None, None))
    assert (f"It runs in <#{_CHANNEL_ID}>" in rendered) is (bound is not None)


# ---- owners ----


async def _make_owner(
    db_factory: async_sessionmaker[AsyncSession], *, tenant_id: uuid.UUID, ma_agent_id: str
) -> uuid.UUID:
    """Make `_USER_ID` the recorded owner of the agent; returns their account id."""
    async with db_factory() as session, session.begin():
        principal = await get_or_create_platform_principal(
            session, platform="slack", external_id=_USER_ID, tenant_id=tenant_id
        )
        await set_owner(
            session,
            tenant_id=tenant_id,
            agent_id=derive_agent_uuid(tenant_id=tenant_id, ma_agent_id=ma_agent_id),
            owner_account_id=principal.account_id,
            source="admin_assigned",
        )
    return principal.account_id


async def _click_as(
    runtime: SlackRuntime, tenant_id: uuid.UUID, *, is_admin: bool
) -> list[dict[str, Any]]:
    with AioResponsesMock() as mock:
        mock.get(_USERS_INFO_PATTERN, payload=_users_info_payload(is_admin=is_admin), repeat=True)  # pyright: ignore[reportUnknownMemberType]
        mock.post(f"{_SLACK_API_BASE}/chat.postEphemeral", payload={"ok": True}, repeat=True)  # pyright: ignore[reportUnknownMemberType]
        await handle_coding_tools_click(
            runtime,
            WorkspaceWebClient(token="xoxb-test").bind_workspace(runtime, _TEAM_ID),
            team_id=_TEAM_ID,
            tenant_id=tenant_id,
            agent_name=_AGENT_NAME,
            channel_id=_CHANNEL_ID,
            user_id=_USER_ID,
            trigger_id="TRIG",
        )
        return _ephemerals(mock)


def _token_of(posted: dict[str, Any]) -> str:
    rendered = json.dumps(posted["blocks"])
    return rendered.split("Authorization: Bearer ")[1].split("\\")[0].split(" ")[0]


async def test_an_owner_mints_a_thirty_day_key_that_acts_as_themselves(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    tenant = await make_tenant(db_session, platform="slack", workspace_id=_TEAM_ID)
    await db_session.commit()
    owner_account = await _make_owner(
        db_session_factory, tenant_id=tenant.id, ma_agent_id=_MA_AGENT_ID
    )
    runtime = _build_runtime(db_session_factory, tenant_id=tenant.id)

    posted = await _click_as(runtime, tenant.id, is_admin=False)

    assert len(posted) == 1 and "Bearer" in json.dumps(posted[0]), "an owner gets a key"
    claims: dict[str, Any] = pyjwt.decode(
        _token_of(posted[0]), b"jwt-secret", algorithms=["HS256"], options={"verify_exp": False}
    )
    assert claims["sub"] == str(owner_account), "the key acts as the owner"
    async with db_session_factory() as session:
        row = await get_mcp_token(session, jti=uuid.UUID(claims["jti"]))
    assert row is not None and row.purpose == "coding"
    assert row.expires_at is not None and row.expires_at - row.created_at == timedelta(days=30)


async def test_an_admins_key_lasts_ninety_days(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    tenant = await make_tenant(db_session, platform="slack", workspace_id=_TEAM_ID)
    await db_session.commit()
    runtime = _build_runtime(db_session_factory, tenant_id=tenant.id)

    posted = await _click_as(runtime, tenant.id, is_admin=True)

    claims: dict[str, Any] = pyjwt.decode(
        _token_of(posted[0]), b"jwt-secret", algorithms=["HS256"], options={"verify_exp": False}
    )
    async with db_session_factory() as session:
        row = await get_mcp_token(session, jti=uuid.UUID(claims["jti"]))
    assert row is not None and row.expires_at is not None
    assert row.expires_at - row.created_at == timedelta(days=90)


async def test_an_owner_of_another_agent_is_refused_and_mints_nothing(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    tenant = await make_tenant(db_session, platform="slack", workspace_id=_TEAM_ID)
    await db_session.commit()
    await _make_owner(db_session_factory, tenant_id=tenant.id, ma_agent_id="agent_not_this_one")
    runtime = _build_runtime(db_session_factory, tenant_id=tenant.id)

    posted = await _click_as(runtime, tenant.id, is_admin=False)

    assert [shown_text(entry) for entry in posted] == [NEEDS_ADMIN_MESSAGE]
    assert "Bearer" not in json.dumps(posted)
