"""Shared fixtures for Teams adapter tests."""

from __future__ import annotations

import asyncio
import dataclasses
import functools
import itertools
import json
import math
import os
import re
import uuid
from collections.abc import AsyncIterator, Awaitable, Callable, Iterator, Sequence
from contextlib import asynccontextmanager, contextmanager
from decimal import Decimal
from pathlib import Path
from typing import Any, Literal, cast
from unittest.mock import AsyncMock, MagicMock, patch

import httpx
import pytest
from anthropic import AsyncAnthropic
from cryptography.fernet import Fernet
from daimon.adapters.teams.app import TeamsApp
from daimon.adapters.teams.http_service import TeamsHttpService, create_teams_http_service
from daimon.adapters.teams.identity import TeamsInbound
from daimon.adapters.teams.output_delivery import TeamsOutputDelivery
from daimon.adapters.teams.runtime import TeamsRuntime
from daimon.core.config import (
    AllowedWorkspacesSettings,
    PrivateChannelMessagesSettings,
    SupportSettings,
    TeamsSettings,
    ThreadParticipationSettings,
    TurnQueueSettings,
)
from daimon.core.defaults.provisioning import provision_tenant
from daimon.core.ma_resolver import new_resolver_cache
from daimon.core.native_admins import GroupLookupFailed, GroupMembers
from daimon.core.posted_controls.teams_card import ADAPTIVE_CARD_TYPE
from daimon.core.process_owner import OwnerHeartbeat
from daimon.core.scope import DeploymentDefault
from daimon.core.tool_safety import OPEN_TOOL_SAFETY
from daimon.core.turn.deps import build_turn_deps
from daimon.core.turn.state import TextBlock, ToolUseBlock, TurnState
from daimon.testing.asgi import asgi_lifespan
from daimon.testing.db import DatabasePreflight, build_test_engine
from daimon.testing.db import committing_sessionmaker as committing_sessionmaker
from daimon.testing.db import db_clean as db_clean
from daimon.testing.db import db_committing_engine as db_committing_engine
from daimon.testing.db import db_committing_pool as db_committing_pool
from daimon.testing.db import db_engine as db_engine
from daimon.testing.db import db_schema as db_schema
from daimon.testing.db import db_session as db_session
from daimon.testing.db import db_session_factory as db_session_factory
from daimon.testing.hang_limit import hang_limit
from daimon.testing.ma import make_agent_env_echo_handler
from daimon.testing.teams_claims import (
    teams_apps_register as teams_apps_register,
)
from jsonschema import Draft6Validator
from jsonschema.exceptions import best_match
from microsoft_teams.api import MessageActivityInput, SentActivity
from microsoft_teams.common import Client, ClientOptions
from microsoft_teams.common.http.client import MiddlewareContext
from mux.testing.drivers.anthropic.ma import build_fake_anthropic
from mux.testing.drivers.anthropic.ma_models import ma_session, ma_session_agent
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker

# Synthetic identifiers only.
ENTRA_TENANT_ID = str(uuid.UUID(int=1))
AAD_OBJECT_ID = str(uuid.UUID(int=2))
OTHER_AAD_OBJECT_ID = str(uuid.UUID(int=3))
BOT_CLIENT_ID = "bot-client-id"
BOT_ACCOUNT_ID = f"28:{BOT_CLIENT_ID}"
SERVICE_URL = "https://smba.trafficmanager.net/test"
CONVERSATION_ID = "a:conversation-1"
CHANNEL_ID = "19:channel-1@thread.tacv2"
THREAD_ID = f"{CHANNEL_ID};messageid=1700000000001"
GROUP_CHAT_ID = "19:group-chat-1@thread.v2"
# The Entra group behind the fixtures' team, as Bot Framework's team details name it.
TEAM_GROUP_ID = "00000000-0000-0000-0000-000000007ea3"
#: `DAIMON_TEAMS__ADMIN_TEAM_ID`: its owners are the deployment admins.
ADMIN_TEAM = "0f2c8a51-7d3e-4b9a-8c61-2e5f4a9b7c10"
DIRECT_CHAT_ID = "a:direct-chat"
USER_NAME = "Ada Lovelace"
# Vendored for an offline test from
# https://raw.githubusercontent.com/microsoft/AdaptiveCards/main/schemas/1.5.0/adaptive-card.json
CARD_SCHEMA = Path(__file__).parent / "data/adaptive-card-v1.5.schema.json"
# Teams' own element, outside the Adaptive Cards schema:
# https://learn.microsoft.com/microsoftteams/platform/task-modules-and-cards/cards/cards-format#codeblock-in-adaptive-cards
CODE_BLOCK = {
    "type": "object",
    "properties": {
        "type": {"enum": ["CodeBlock"]},
        "codeSnippet": {"type": "string"},
        "language": {"type": "string"},
        "startLineNumber": {"type": "number"},
    },
    "required": ["type", "codeSnippet"],
    "additionalProperties": False,
}
# Teams' people picker, outside the Adaptive Cards 1.5 schema:
# https://learn.microsoft.com/microsoftteams/platform/task-modules-and-cards/cards/people-picker
DATA_QUERY = {
    "type": "object",
    "properties": {
        "type": {"enum": ["Data.Query"]},
        "dataset": {"enum": ["graph.microsoft.com/users"]},
    },
    "required": ["type", "dataset"],
    "additionalProperties": False,
}
MAX_ACTIVITY_BYTES = 26_000  # a margin under Teams' 28 KB


def teams_settings(
    *,
    enabled: bool = True,
    public_url: str | None = None,
) -> TeamsSettings:
    return TeamsSettings.model_validate(
        {
            "client_id": BOT_CLIENT_ID,
            "client_secret": "test-secret",
            "tenant_id": ENTRA_TENANT_ID,
            "enabled": enabled,
            "public_url": public_url,
        }
    )


def make_message_activity(
    *,
    text: str = "hello daimon",
    activity_id: str = "activity-1",
    conversation_id: str = CONVERSATION_ID,
    conversation_type: str = "personal",
    tenant_id: str = ENTRA_TENANT_ID,
    channel_tenant_id: str | None = ENTRA_TENANT_ID,
    aad_object_id: str | None = AAD_OBJECT_ID,
    channel_id: str = "msteams",
    is_group: bool | None = None,
    mention_bot: bool = False,
    service_url: str = SERVICE_URL,
    targeted: bool = False,
) -> dict[str, object]:
    """An inbound Bot Framework `message` activity, camelCase as Teams posts it.

    `mention_bot` prefixes an `<at>` mention of the bot, as a channel post has;
    `targeted` sends it to the bot alone, as a slash command does.
    """
    conversation: dict[str, object] = {
        "id": conversation_id,
        "conversationType": conversation_type,
        "tenantId": tenant_id,
    }
    if is_group is None and conversation_type != "personal":
        is_group = True  # Teams marks every channel and group chat.
    if is_group is not None:
        conversation["isGroup"] = is_group
    from_: dict[str, object] = {"id": f"29:{aad_object_id or 'unknown'}"}
    if aad_object_id is not None:
        from_["aadObjectId"] = aad_object_id
    channel_data: dict[str, object] = {}
    if channel_tenant_id is not None:
        channel_data["tenant"] = {"id": channel_tenant_id}
    if conversation_type == "channel":
        channel_data["channel"] = {"id": conversation_id.split(";", 1)[0]}
        channel_data["team"] = {"id": "19:team@thread.tacv2"}
    entities: list[dict[str, object]] = []
    if mention_bot:
        mention = "<at>daimon</at>"
        text = f"{mention} {text}"
        entities.append(
            {
                "type": "mention",
                "text": mention,
                "mentioned": {"id": BOT_ACCOUNT_ID, "name": "daimon"},
            }
        )
    return {
        "type": "message",
        "id": activity_id,
        "channelId": channel_id,
        "serviceUrl": service_url,
        "from": from_,
        "conversation": conversation,
        "recipient": {"id": BOT_ACCOUNT_ID} | ({"isTargeted": True} if targeted else {}),
        "text": text,
        "entities": entities,
        "channelData": channel_data,
    }


def make_group_activity(**kwargs: Any) -> dict[str, object]:
    """A group chat message that @mentions the bot."""
    params: dict[str, Any] = {
        "conversation_id": GROUP_CHAT_ID,
        "conversation_type": "groupChat",
        "mention_bot": True,
    }
    return make_message_activity(**(params | kwargs))


def make_channel_activity(**kwargs: Any) -> dict[str, object]:
    """A channel-thread reply that @mentions the bot."""
    params: dict[str, Any] = {
        "conversation_id": THREAD_ID,
        "conversation_type": "channel",
        "mention_bot": True,
    }
    return make_message_activity(**(params | kwargs))


def make_invoke(
    name: str,
    value: dict[str, object],
    *,
    user: str = AAD_OBJECT_ID,
    chat: str = CONVERSATION_ID,
    kind: Literal["personal", "channel", "groupChat"] = "personal",
) -> dict[str, object]:
    """An inbound invoke, sent from the card message `m-7`."""
    channel = {"channel": {"id": chat.split(";", 1)[0]}, "team": {"id": "19:team@thread.tacv2"}}
    return {
        "type": "invoke",
        "name": name,
        "id": f"invoke-{uuid.uuid4()}",
        "channelId": "msteams",
        "serviceUrl": SERVICE_URL,
        "from": {"id": f"29:{user}", "aadObjectId": user, "name": USER_NAME},
        "recipient": {"id": BOT_ACCOUNT_ID, "name": "daimon"},
        "conversation": {"id": chat, "conversationType": kind, "tenantId": ENTRA_TENANT_ID},
        "channelData": channel if kind == "channel" else {},
        "replyToId": "m-7",
        "value": value,
    }


def make_card_action(
    verb: str, op: str, *, user: str = AAD_OBJECT_ID, **data: object
) -> dict[str, object]:
    """A click on an `Action.Execute` button routed to `verb`."""
    action = {"type": "Action.Execute", "verb": verb, "data": {"action": verb, "op": op} | data}
    return make_invoke("adaptiveCard/action", {"action": action, "trigger": "manual"}, user=user)


def make_inbound(
    text: str = "hi",
    *,
    user: str = AAD_OBJECT_ID,
    conversation: str = CONVERSATION_ID,
    kind: Literal["dm", "channel", "group"] = "dm",
    setup_thread_id: str | None = None,
) -> TeamsInbound:
    return TeamsInbound(
        kind=kind,
        entra_tenant_id=ENTRA_TENANT_ID,
        user_id=user,
        conversation_id=conversation,
        channel_id=conversation,
        activity_id=str(uuid.uuid4()),
        text=text,
        service_url=SERVICE_URL,
        setup_thread_id=setup_thread_id,
    )


async def bot_token() -> str:
    return "bot-token"


def teams_update_error(body: dict[str, Any]) -> str | None:
    """Why Teams refuses this edit, in its words; None when it takes it.

    An edit replaces one Teams message, and text beside any attachment, a card
    or an image, is two. A new post of both is split into two messages.
    """
    if body.get("text") and body.get("attachments"):
        return "Activity resulted into multiple skype activities"
    return None


@dataclasses.dataclass
class SentRequest:
    """One recorded outbound SDK HTTP call."""

    method: str
    url: str
    body: dict[str, object]


@dataclasses.dataclass
class TeamsApiFake:
    """SDK middleware that fabricates every outbound Bot Framework response.

    Passed to `create_teams_http_service(client=...)`; nothing reaches the
    network. POST /activities answers with `m-<n>`; PUT echoes the id; team
    details name `TEAM_GROUP_ID`; everyone is a member, with 1:1 chat `DIRECT_CHAT_ID`.
    """

    requests: list[SentRequest] = dataclasses.field(default_factory=list[SentRequest])
    posted: int = 0
    channels: dict[str, str] = dataclasses.field(default_factory=dict[str, str])
    """Every team's channels, by id, as its conversation listing names them."""
    kinds: dict[str, str | None] = dataclasses.field(default_factory=dict[str, str | None])
    """The kind of each of `channels` that is not a standard one."""
    names: dict[str, str] = dataclasses.field(default_factory=dict[str, str])
    """Roster names by Entra object id; a member lookup answers with the person's name."""
    absent: set[str] = dataclasses.field(default_factory=set[str])
    """Entra object ids no roster has: a member lookup answers 404."""

    async def send(
        self,
        context: MiddlewareContext,
        next: Callable[[], Awaitable[httpx.Response]],
    ) -> httpx.Response:
        del next
        body: dict[str, object] = {}
        if isinstance(context.json, dict):
            body = context.json
        elif context.content:
            try:
                body = json.loads(context.content)
            except (json.JSONDecodeError, UnicodeDecodeError, TypeError):
                body = {}
        self.requests.append(SentRequest(method=context.method, url=context.url, body=body))
        request = httpx.Request(context.method, context.url)
        update = re.search(
            r"/v3/conversations/[^/]+/activities/([^/]+)$", httpx.URL(context.url).path
        )
        team = re.search(r"/v3/teams/([^/]+)$", httpx.URL(context.url).path)
        if context.method == "GET" and httpx.URL(context.url).path.endswith("/conversations"):
            listed = [
                {"id": c, "name": n, "type": self.kinds.get(c, "standard")}
                for c, n in self.channels.items()
            ]
            if "/v3/teams/" in context.url:
                return httpx.Response(200, json={"conversations": listed}, request=request)
        if context.method == "GET" and team:
            details = {"id": team.group(1), "aadGroupId": TEAM_GROUP_ID}
            return httpx.Response(200, json=details, request=request)
        if context.method == "GET" and httpx.URL(context.url).path.endswith("/members"):
            ours = {
                "id": f"29:{AAD_OBJECT_ID}",
                "aadObjectId": AAD_OBJECT_ID,
                "tenantId": ENTRA_TENANT_ID,
                "userRole": "user",
            }
            roster = [
                ours,
                {"id": BOT_ACCOUNT_ID, "name": "daimon"},
            ]
            return httpx.Response(200, json=roster, request=request)
        if context.method == "GET" and "/members/" in context.url:
            aad_object_id = httpx.URL(context.url).path.rsplit("/", 1)[-1]
            if aad_object_id in self.absent:
                return httpx.Response(404, json={}, request=request)
            # As Teams answers for one of our own members.
            member = {
                "id": "29:member",
                "aadObjectId": aad_object_id,
                "tenantId": ENTRA_TENANT_ID,
                "userRole": "user",
            }
            if aad_object_id in self.names:
                member["name"] = self.names[aad_object_id]
            return httpx.Response(200, json=member, request=request)
        if context.method == "POST" and httpx.URL(context.url).path.endswith("/v3/conversations"):
            return httpx.Response(200, json={"id": DIRECT_CHAT_ID}, request=request)
        if context.method == "PUT" and update:
            if (refused := teams_update_error(body)) is not None:
                error = {"error": {"code": "BadSyntax", "message": refused}}
                return httpx.Response(400, json=error, request=request)
            return httpx.Response(200, json={"id": update.group(1)}, request=request)
        if context.method == "POST" and re.search(r"/conversations/[^/]+/activities$", context.url):
            self.posted += 1
            return httpx.Response(200, json={"id": f"m-{self.posted}"}, request=request)
        return httpx.Response(200, json={}, request=request)

    @property
    def activity_requests(self) -> list[SentRequest]:
        return [r for r in self.requests if "/activities" in r.url]

    @property
    def private_requests(self) -> list[SentRequest]:
        """Activities only their recipient sees, as channel commands are answered."""
        return [r for r in self.activity_requests if "isTargetedActivity=true" in r.url]


@functools.cache
def card_validator() -> Draft6Validator:
    schema = json.loads(CARD_SCHEMA.read_text())
    schema["definitions"]["ImplementationsOf.Element"]["anyOf"].append(CODE_BLOCK)
    schema["definitions"]["Input.ChoiceSet"]["properties"]["choices.data"] = DATA_QUERY
    return Draft6Validator(schema)


def assert_card_renders(content: dict[str, Any]) -> None:
    error = best_match(card_validator().iter_errors(content))
    assert error is None, f"{list(error.absolute_path)}: {error.message[:300]}"
    version = tuple(int(part) for part in content["version"].split("."))
    assert version <= (1, 5), f"Teams renders up to 1.5, not {content['version']}"


def notice_text(response: Any) -> str:
    """The text of the one-line dialog that answers a click opening a dialog.

    Teams shows "Unable to reach app" for a bare `message` task there, so an open
    that refuses answers with `continue` and a single text block.
    """
    assert response["task"]["type"] == "continue", response
    [line] = response["task"]["value"]["card"]["content"]["body"]
    return line["text"]


def assert_teams_accepts(request: SentRequest) -> None:
    """One recorded activity as Teams takes it: renderable cards, under its size cap, and
    an edit naming the activity it replaces."""
    attachments = cast(list[dict[str, Any]], request.body.get("attachments") or [])
    for attachment in attachments:
        content = attachment.get("content")
        if (
            isinstance(content, dict)
            and cast(dict[str, Any], content).get("type") == "AdaptiveCard"
        ):
            assert attachment.get("contentType") == ADAPTIVE_CARD_TYPE, "Teams shows a card by type"
        if attachment.get("contentType") == ADAPTIVE_CARD_TYPE:
            assert_card_renders(cast(dict[str, Any], content))
    size = len(httpx.Request(request.method, request.url, json=request.body).content)
    assert size < MAX_ACTIVITY_BYTES, f"{size:,} bytes; keep it under {MAX_ACTIVITY_BYTES:,}"
    if request.method == "PUT":
        edited = re.search(r"/activities/([^/]+)$", httpx.URL(request.url).path)
        assert edited and request.body.get("id") == edited.group(1), "an edit names its activity"
    assert teams_update_error(request.body) is None, "an activity stays one Teams message"


def build_teams_client(fake: TeamsApiFake) -> Client:
    client = Client(ClientOptions())
    client.use(fake)
    return client


@dataclasses.dataclass
class FakeSender:
    """A `TeamsSender` recording every send. Indices in `fail_on` raise; in
    `refuse_on` they answer `refuse_status`; in `timeout_on` they time out after landing
    (odd: httpx, even: asyncio). An edit Teams would refuse answers 400, as
    Teams does; a new post of text and attachments fails the test."""

    sent: list[tuple[str, MessageActivityInput, str | None]] = dataclasses.field(
        default_factory=list[tuple[str, MessageActivityInput, str | None]]
    )
    fail_on: set[int] = dataclasses.field(default_factory=set[int])
    timeout_on: set[int] = dataclasses.field(default_factory=set[int])
    refuse_on: set[int] = dataclasses.field(default_factory=set[int])
    refuse_status: int = 413

    async def send(
        self, conversation_id: str, activity: MessageActivityInput, *, service_url: str | None
    ) -> SentActivity:
        index = len(self.sent)
        self.sent.append((conversation_id, activity.model_copy(deep=True), service_url))
        if index in self.fail_on:
            raise httpx.ConnectError("unreachable")
        if index in self.timeout_on:
            raise httpx.ReadTimeout("slow") if index % 2 else TimeoutError()
        if index in self.refuse_on:
            request = httpx.Request("POST", f"https://teams.test/conversations/{conversation_id}")
            response = httpx.Response(self.refuse_status, request=request)
            raise httpx.HTTPStatusError("refused", request=request, response=response)
        body = activity.model_dump(mode="json", by_alias=True, exclude_none=True)
        if activity.id is not None and (refused := teams_update_error(body)) is not None:
            request = httpx.Request("PUT", f"https://teams.test/activities/{activity.id}")
            response = httpx.Response(400, json={"error": {"message": refused}}, request=request)
            raise httpx.HTTPStatusError(refused, request=request, response=response)
        assert teams_update_error(body) is None, "Teams splits text and attachments in two"
        return SentActivity(id=activity.id or f"m-{index + 1}", activity_params=activity)

    @property
    def activities(self) -> list[MessageActivityInput]:
        return [activity for _, activity, _ in self.sent]


def build_teams_runtime(
    db_factory: async_sessionmaker[AsyncSession],
    *,
    anthropic: AsyncAnthropic | None = None,
    teams: TeamsSettings | None = None,
    http_client: httpx.AsyncClient | None = None,
    deployment_default: DeploymentDefault | None = None,
    private_channel_messages: bool = False,
    admins: tuple[str, ...] = (),
    allowed_workspaces: AllowedWorkspacesSettings | None = None,
    writes_messages: bool = False,
) -> TeamsRuntime:
    """A runtime over the test DB and a fake MA transport, with real turn deps.

    Outbound HTTP never reaches the network: it answers 404 unless given.
    `admins` own `ADMIN_TEAM`, which is then the admin team.
    """
    settings = MagicMock()
    settings.agent_identity.enabled = False
    settings.teams = teams or teams_settings()
    settings.allowed_workspaces = allowed_workspaces or AllowedWorkspacesSettings()
    if admins:
        settings.teams = settings.teams.model_copy(update={"admin_team_id": ADMIN_TEAM})
    settings.turn_queue = TurnQueueSettings()
    settings.features = {"dm_debounce_seconds": "0"}  # a test sets the wait it needs
    settings.crypto.keys = ()
    settings.mcp.public_url = None
    settings.defaults_root = MagicMock()
    settings.billing.markup = Decimal("1.0")
    settings.billing.signup_credit = Decimal("0")
    settings.tool_safety = OPEN_TOOL_SAFETY
    settings.thread_participation = ThreadParticipationSettings()
    settings.support = SupportSettings()  # Escalation off unless a test turns it on.
    settings.private_channel_messages = PrivateChannelMessagesSettings(
        enabled=private_channel_messages
    )
    client = anthropic or build_fake_anthropic(make_agent_env_echo_handler())
    deployment_default = deployment_default or DeploymentDefault(
        agent_name="daimon", environment_name="default"
    )
    resolver_cache = new_resolver_cache()
    return TeamsRuntime(
        settings=settings,
        anthropic=client,
        sessionmaker=db_factory,
        billing_config=None,
        http_client=http_client
        or httpx.AsyncClient(transport=httpx.MockTransport(lambda _: httpx.Response(404))),
        resolver_cache=resolver_cache,
        turn_deps=build_turn_deps(
            settings,
            client,
            db_factory,
            deployment_default=deployment_default,
            resolver_cache=resolver_cache,
            billing_config=None,
        ),
        deployment_default=deployment_default,
        team_owners=admin_team(admins) if admins else None,
        heartbeat=OwnerHeartbeat(confirmed_at=math.inf),  # alive until the test ends it
        writes_messages=writes_messages,
    )


def admin_team(owners: Sequence[str]) -> GroupMembers:
    """Graph's owner read: `owners` own `ADMIN_TEAM`; any other team is refused."""

    async def read(group_id: str) -> frozenset[str]:
        if group_id != ADMIN_TEAM:
            raise GroupLookupFailed("not the test's admin team (status 404)")
        return frozenset(owners)

    return read


@contextmanager
def patched_admission() -> Iterator[None]:
    """Admission resolves a fake agent and binding creates a fake MA session."""
    with (
        patch("daimon.core.turn.admission.resolve_agent", new_callable=AsyncMock) as agent,
        patch("daimon.core.turn.admission.resolve_environment", new_callable=AsyncMock) as env,
        patch("daimon.core.spend_gate.is_over_balance", new_callable=AsyncMock) as balance,
        patch("daimon.core.turn.prepare.create_session", new_callable=AsyncMock) as create,
    ):
        agent.return_value = "agent_test_id"
        env.return_value = "env_test_id"
        balance.return_value = False
        minted = itertools.count(1)

        async def mint_session(*_args: Any, **_kwargs: Any) -> Any:
            # A real create returns a new id each call, and the mux state store
            # refuses one session bound to two slots (`stores/mux_state.py`).
            return ma_session(
                id=f"sess-teams-{next(minted)}",
                agent=ma_session_agent(id="agent_test_id"),
                environment_id="env_test_id",
            )

        create.side_effect = mint_session
        yield


@asynccontextmanager
async def running_service(
    runtime: TeamsRuntime, fake: TeamsApiFake
) -> AsyncIterator[TeamsHttpService]:
    """The real HTTP service over `runtime`, started, with `fake` as the Bot Framework."""
    settings = runtime.settings.teams
    assert settings is not None
    service = create_teams_http_service(
        settings=settings, runtime=runtime, client=build_teams_client(fake)
    )
    async with asgi_lifespan(service.app):
        # One shared test connection: let the boot sweep finish first.
        await service.turns.start()
        yield service


async def settle(teams: TeamsApp) -> None:
    """Wait until every task `teams` spawned has ended."""
    async with hang_limit("the Teams tasks to end"):
        while teams._tasks:
            await asyncio.gather(*list(teams._tasks))
            await asyncio.sleep(0)  # lets a finished task's done callback drop it


async def finish_turns(teams: TeamsApp) -> None:
    """Let every turn run, then drain: one reaching its start during a drain is held."""
    await settle(teams)
    await teams.drain(timeout=30)


async def post_activity(service: TeamsHttpService, payload: dict[str, object]) -> Any:
    """POST one activity to `/api/messages`; the invoke response body, if any."""
    transport = httpx.ASGITransport(app=service.app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        response = await client.post("/api/messages", json=payload)
    assert response.status_code == 200, response.text
    return response.json() if response.content else None


@contextmanager
def patched_turns(
    answer: str = "On it.",
    *,
    tools: Sequence[ToolUseBlock] = (),
    refused: Exception | None = None,
) -> Iterator[list[dict[str, Any]]]:
    """Admission patched and every MA turn calling `tools`, then answering `answer`, or
    raising `refused` before it answers.

    Yields each turn's kwargs.
    """
    turns: list[dict[str, Any]] = []

    async def fake_run_turn(*, lifecycle: Any, **kwargs: Any) -> TurnState:
        turns.append(kwargs)
        if refused is not None:
            raise refused
        state = TurnState(content=[*tools, TextBlock(kind="text", text=answer)])
        await lifecycle.on_terminal_success(state)
        return state

    with patched_admission(), patch("daimon.core.turn.run.run_turn", side_effect=fake_run_turn):
        yield turns


@pytest.fixture
def instant_output_settle() -> Iterator[None]:
    """`TeamsApp` sweeps a turn's outputs on the production poll schedule, minus the waiting.

    The sweep's settle schedule counts the delays it asks `sleep` for, not the clock, so a
    zero-length sleep walks the same polls (2 s, 4 s) in the same order. For a test about
    the turn rather than the settle floor.
    """

    async def no_wait(_delay: float) -> None:
        await asyncio.sleep(0)

    with patch(
        "daimon.adapters.teams.app.TeamsOutputDelivery",
        functools.partial(TeamsOutputDelivery, sleep=no_wait),
    ):
        yield


@pytest.fixture
async def provisioned_tenant(db_session_factory: async_sessionmaker[AsyncSession]) -> None:
    await provision_tenant(db_session_factory, platform="teams", workspace_id=ENTRA_TENANT_ID)


@pytest.fixture(autouse=True)
def older_card_mode(plain_cards: None) -> None:
    """Most tests are about the turn, not the card: they run on the plain card and the answer
    that replaces it. A test of the defaults reads its own settings."""


@pytest.fixture(autouse=True)
def no_boot_provisioning() -> Iterator[AsyncMock]:
    """Boot provisioning reconciles against MA; service tests skip it."""
    with patch(
        "daimon.adapters.teams.app.provision_configured_tenant", new_callable=AsyncMock
    ) as provision:
        yield provision


@pytest.fixture(autouse=True)
def no_wake_poller() -> Iterator[AsyncMock]:
    """The wake poller would share the test connection with the turn under test."""
    with patch("daimon.adapters.teams.app.run_wake_poller", new_callable=AsyncMock) as poller:
        yield poller


@pytest.fixture(autouse=True)
def no_delivery_poller() -> Iterator[AsyncMock]:
    """The routine delivery poller would share the test connection too."""
    with patch("daimon.adapters.teams.app.run_delivery_poller", new_callable=AsyncMock) as poller:
        yield poller


@pytest.fixture(autouse=True)
def routed_personal_chat() -> Iterator[AsyncMock]:
    """Personal chats start already routed; `test_personal_chat.py` covers the routing."""
    with patch(
        "daimon.adapters.teams.app.route_personal_chat", new_callable=AsyncMock, return_value=True
    ) as route:
        yield route


@pytest.fixture(autouse=True)
def no_channel_listing() -> Iterator[AsyncMock]:
    """The channel listing round would share the test connection too."""
    with patch("daimon.adapters.teams.app.run_channel_listing", new_callable=AsyncMock) as loop:
        yield loop


@pytest.fixture(autouse=True)
def no_admission_reclaimer() -> Iterator[AsyncMock]:
    """The periodic reclaim would share the test connection too; boot's pass still runs."""
    with patch("daimon.adapters.teams.app.TeamsApp._reclaim_loop", new_callable=AsyncMock) as loop:
        yield loop


@pytest.fixture(autouse=True)
def no_message_pass() -> Iterator[AsyncMock]:
    """The pass would share the test connection too; its own tests run a round by hand."""
    with patch("daimon.adapters.teams.app.TeamsApp._run_passes", new_callable=AsyncMock) as loop:
        yield loop


@pytest.fixture(autouse=True)
def no_restart_catch_up() -> Iterator[AsyncMock]:
    """The boot's Graph catch-up would share the test connection too; its own tests run it."""
    with patch(
        "daimon.adapters.teams.restart_catch_up.RestartCatchUp.run", new_callable=AsyncMock
    ) as run:
        yield run


@pytest.fixture
def teams_api_fake() -> TeamsApiFake:
    return TeamsApiFake()


@pytest.fixture
def entra_env(monkeypatch: pytest.MonkeyPatch) -> None:
    """Allow unauthenticated ingress; the SDK reads this at `App` construction."""
    monkeypatch.setenv("DANGEROUSLY_ALLOW_UNAUTHENTICATED_REQUESTS", "true")


@pytest.fixture
def teams_process_env(
    monkeypatch: pytest.MonkeyPatch, entra_env: None, db_preflight: DatabasePreflight
) -> None:
    """The settings of a real Teams process, read from its environment."""
    for name in [name for name in os.environ if name.startswith("DAIMON_")]:
        monkeypatch.delenv(name)
    for name, value in {
        "DATABASE__URL": db_preflight.url,
        "ANTHROPIC__API_KEY": "test-key",
        "CRYPTO__KEYS": f'["{Fernet.generate_key().decode()}"]',
        "TEAMS__CLIENT_ID": BOT_CLIENT_ID,
        "TEAMS__CLIENT_SECRET": "test-secret",
        "TEAMS__TENANT_ID": ENTRA_TENANT_ID,
    }.items():
        monkeypatch.setenv(f"DAIMON_{name}", value)


@pytest.fixture
def stub_bot_token(monkeypatch: pytest.MonkeyPatch) -> None:
    """Skip MSAL token acquisition, which no local fake can intercept.

    Stubbed at `get_app_token`, which the SDK's bot token and the adapter's
    pasted-image fetch both go through.
    """
    from microsoft_teams.apps.token_manager import TokenManager

    async def _fake_token(self: TokenManager, *args: object, **kwargs: object) -> object:
        return "test-bot-token"

    monkeypatch.setattr(TokenManager, "get_app_token", _fake_token)


@pytest.fixture
async def service_session_factory(
    db_engine: AsyncEngine,
    db_schema: str,
    db_clean: None,
) -> AsyncIterator[async_sessionmaker[AsyncSession]]:
    """Independent pooled transactions for services and background demotions.

    Preparation opens another authorization read while holding its fence. The
    shared fixture connection cannot model this concurrency, and its pool
    reserves one of only two slots for the fixture itself.
    """
    engine = build_test_engine(
        db_engine.url.render_as_string(hide_password=False),
        db_schema,
        pool_size=4,
        max_overflow=2,
        pool_timeout=10,
    )
    try:
        yield async_sessionmaker(engine, expire_on_commit=False)
    finally:
        await engine.dispose()


def shown_text(activity: MessageActivityInput) -> str | None:
    """What a person reads in `activity`: its text, else its notice card's first text block."""
    if activity.text:
        return activity.text
    for attachment in activity.attachments or []:
        items = getattr(attachment.content, "body", None) or []
        while items:
            first = items[0]
            if getattr(first, "text", None):
                return first.text
            items = getattr(first, "items", None) or []
        fallback = getattr(attachment.content, "fallback_text", None)
        if fallback:
            return fallback
    return None
