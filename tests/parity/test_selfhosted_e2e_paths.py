"""Each way a self-hosted reply starts, end to end: the platform's own entry point, the real
admission, the harness on pi and the ledger. Only the chat platform's API, pi and the model
gateway are fakes."""

from __future__ import annotations

import json
import re
import time
import uuid
from collections.abc import AsyncIterator
from dataclasses import dataclass, replace
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import httpx
import pytest
from aioresponses import aioresponses
from anthropic import AsyncAnthropic
from cryptography.fernet import Fernet
from daimon.adapters.slack import direct_messages as slack_dms
from daimon.adapters.slack.runtime import SlackRuntime
from daimon.adapters.web.app import create_app
from daimon.adapters.web.cookies import new_session_token, token_sha256
from daimon.adapters.web.runtime import WebRuntime
from daimon.adapters.web.turns import WebTurns
from daimon.core.anthropic_guard import ANTHROPIC_UNCONFIGURED_PLACEHOLDER
from daimon.core.config import Settings, WebSettings
from daimon.core.github_credentials import build_multifernet, encrypt_token
from daimon.core.stores import web_logins, web_people, web_sessions
from daimon.core.stores.domain import FeatureTarget
from daimon.core.stores.feature_values import set_feature_value
from daimon.core.stores.slack_bot_tokens import upsert_slack_bot_token
from mux.testing.drivers.anthropic.ma import MARouter
from mux.testing.fake_model_server import Usage, say
from sqlalchemy.ext.asyncio import AsyncEngine, async_sessionmaker

from .drivers.slack_driver import (
    SlackDriver,
    _extract_posted_texts,  # pyright: ignore[reportPrivateUsage]
    _register_slack_defaults,  # pyright: ignore[reportPrivateUsage]
)
from .selfhosted_e2e import CHANNEL, E2E, MARKUP, PERSON, WORKSPACE, cost, replying, selfhosted_e2e

SLACK_API = "https://slack.com/api"


@pytest.fixture
async def e2e(
    db_committing_engine: AsyncEngine,
    db_clean: None,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> AsyncIterator[E2E]:
    sm = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    async with selfhosted_e2e(sm, tmp_path, monkeypatch) as kit:
        yield kit


async def billed_once(e2e: E2E, input_tokens: int, output_tokens: int) -> None:
    [debit] = await e2e.ledger()
    assert (debit.reason, debit.estimate) == ("turn_debit", None)
    assert -debit.delta_usd == cost(input_tokens, output_tokens) * MARKUP


@dataclass
class SelfHostedSlack(SlackDriver):
    """The Slack app over the kit's turn parts; Slack's Web API is faked by the driver."""

    e2e: Any = None

    def _make_runtime(self, *args: Any, **kwargs: Any) -> SlackRuntime:
        runtime = super()._make_runtime(*args, **kwargs)
        deps = self.e2e.deps
        settings = runtime.settings
        settings.mcp = deps.mcp
        return replace(runtime, turn_deps=deps, anthropic=deps.anthropic)

    async def mention(self, text: str) -> list[str]:
        return await self.dispatch_turn(
            sessionmaker=self.e2e.sessionmaker,
            router=MARouter(),
            tenant_id=self.e2e.tenant_id,
            workspace_id=WORKSPACE,
            channel_id=CHANNEL,
            user_id=PERSON,
            text=text,
        )

    async def direct_message(self, text: str) -> list[str]:
        """`/dm-me` in the channel, then a private message there, answered at once."""
        e2e, key = self.e2e, Fernet.generate_key().decode()
        async with e2e.sessionmaker.begin() as db:
            token = encrypt_token(build_multifernet((key,)), "xoxb-e2e")
            await upsert_slack_bot_token(db, team_id=WORKSPACE, encrypted_token=token)
            for feature, value in (("direct_messages", "on"), ("dm_debounce_seconds", "0")):
                await set_feature_value(
                    db,
                    tenant_id=e2e.tenant_id,
                    target=FeatureTarget("workspace"),
                    key=feature,
                    value=value,
                    set_by=None,
                    surface="cli",
                )
        await self.set_no_request_channel(e2e.sessionmaker, e2e.tenant_id)
        runtime = self._make_runtime(e2e.sessionmaker, MARouter(), fernet_key=key)
        member = {"id": PERSON, "team_id": WORKSPACE}
        dm = {"type": "message", "channel_type": "im", "channel": "D1", "user": PERSON}
        with aioresponses() as slack:
            slack.get(  # pyright: ignore[reportUnknownMemberType]
                re.compile(r"https://slack\.com/api/users\.info.*"),
                payload={"ok": True, "user": member},
                headers={"X-OAuth-Scopes": "im:history,im:write"},
                repeat=True,
            )
            _register_slack_defaults(slack, team_id=WORKSPACE)
            for method, body in (
                ("conversations.history", {"messages": []}),
                ("conversations.open", {"channel": {"id": "D1"}}),
                ("reactions.remove", {}),
            ):
                for verb in (slack.get, slack.post):  # pyright: ignore[reportUnknownMemberType]
                    verb(
                        re.compile(rf"{SLACK_API}/{method}.*"),
                        payload={"ok": True, **body},
                        repeat=True,
                    )
            command = {"team_id": WORKSPACE, "user_id": PERSON, "channel_id": CHANNEL, "text": ""}
            await slack_dms.handle_dm_command(runtime, command)
            await slack_dms.handle_direct_message(
                runtime, {**dm, "ts": f"{time.time():.6f}", "text": text}, team_id=WORKSPACE
            )
            return _extract_posted_texts(slack)


async def test_a_slack_channel_mention_gets_a_self_hosted_reply(e2e: E2E) -> None:
    e2e.pi.script(replying("Hello from the harness"))
    e2e.gateway.script(
        [say("Hello from the harness", usage=Usage(input_tokens=100, output_tokens=20))]
    )

    posted = await SelfHostedSlack(e2e=e2e).mention("Say hello")

    assert any("Hello from the harness" in text for text in posted), posted
    await billed_once(e2e, 100, 20)


async def test_a_slack_private_message_gets_a_self_hosted_reply(e2e: E2E) -> None:
    e2e.pi.script(replying("Hello in private"))
    e2e.gateway.script([say("Hello in private", usage=Usage(input_tokens=100, output_tokens=20))])

    posted = await SelfHostedSlack(e2e=e2e).direct_message("Say hello")

    assert any("Hello in private" in text for text in posted), posted
    await billed_once(e2e, 100, 20)


WEB_URL = "https://web.example.com"


def no_anthropic(request: httpx.Request) -> httpx.Response:
    raise AssertionError(f"a self-hosted web chat reached Anthropic: {request.url}")


async def web_chat(e2e: E2E, text: str) -> dict[str, Any]:
    """A team member signed in to the web app, on the account their Slack identity holds, sends
    `text` in a new chat through the app's own routes; the event that ends its stream."""
    token, now = new_session_token(), datetime.now(UTC)
    async with e2e.sessionmaker.begin() as db:
        person = await web_people.upsert_member(
            db,
            tenant_id=e2e.tenant_id,
            account_id=e2e.account_id,
            display_name="Ada",
            workspace_name="Acme",
            email="ada@example.com",
            new_person_id=uuid.uuid4(),
        )
        login = await web_logins.prove_account(
            db, provider="slack", subject=PERSON, display_name="Ada", now=now
        )
        await web_sessions.create_session(
            db,
            token_sha256=token_sha256(token),
            provider="slack",
            issuer="",
            subject=PERSON,
            people=[person],
            ttl=timedelta(days=1),
            now=now,
            login_id=login.login_id,
        )
    settings = Settings(_env_file=None)  # pyright: ignore[reportCallIssue]
    web = WebSettings(public_url=WEB_URL, render_interval_s=0.01)  # pyright: ignore[reportCallIssue]
    # As on an install with no Anthropic key, whose agents are all Daimon's own records.
    keyless = AsyncAnthropic(
        api_key=ANTHROPIC_UNCONFIGURED_PLACEHOLDER,
        http_client=httpx.AsyncClient(transport=httpx.MockTransport(no_anthropic)),
    )
    turns = WebTurns(settings, web, replace(e2e.deps, anthropic=keyless))
    async with httpx.AsyncClient() as http:
        runtime = WebRuntime(
            settings=settings,
            web=web,
            sessionmaker=e2e.sessionmaker,
            http_client=http,
            fernet=build_multifernet((Fernet.generate_key().decode(),)),
            turns=turns,
        )
        transport = httpx.ASGITransport(app=create_app(runtime))
        async with httpx.AsyncClient(transport=transport, base_url=WEB_URL) as client:
            client.cookies.set("__Host-daimon_web", token, domain="web.example.com")
            client.headers.update({"X-Daimon-Web": "1", "Origin": WEB_URL})
            [agent] = (await client.get("/api/chat/agents")).json()
            chat = (await client.post("/api/chat/sessions", json={"agent_id": agent["id"]})).json()
            sent = await client.post(
                f"/api/chat/sessions/{chat['id']}/messages",
                json={"id": str(uuid.uuid4()), "content": text, "attachments": []},
            )
            await turns.drain(10)
    frames = [
        json.loads(line.removeprefix("data: "))
        for line in sent.text.splitlines()
        if line.startswith("data: ")
    ]
    return frames[-1]


async def test_a_web_chat_gets_a_self_hosted_reply(e2e: E2E) -> None:
    e2e.pi.script(replying("Hello on the web"))
    e2e.gateway.script([say("Hello on the web", usage=Usage(input_tokens=100, output_tokens=20))])

    done = await web_chat(e2e, "Say hello")

    assert done["type"] == "done" and "Hello on the web" in done["message"]["content"], done
    await billed_once(e2e, 100, 20)
