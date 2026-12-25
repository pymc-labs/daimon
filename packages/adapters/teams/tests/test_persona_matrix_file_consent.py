"""Mocked permission tests for a staged Teams file-consent offer."""

from __future__ import annotations

import json
import re
from collections.abc import AsyncIterator
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, Literal

import httpx
import pytest
from daimon.core import output_delivery
from daimon.core.output_runtime import AnthropicOutputRuntime
from daimon.testing.builders import file_meta
from mux.contracts.ids import Scope
from mux.testing.drivers.anthropic.ma import MARouter, build_fake_anthropic, list_response
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from .conftest import (
    ADMIN_TEAM,
    build_teams_runtime,
    finish_turns,
    make_inbound,
    post_activity,
    running_service,
)
from .personas import PERSONAS, OwnerGraphFake, Persona, PersonaTeamsApiFake

pytestmark = pytest.mark.usefixtures("entra_env", "stub_bot_token", "provisioned_tenant")
DATA = Path(__file__).parent / "data/activities"


def _payload(action: Literal["accept", "decline"], actor: Persona) -> dict[str, Any]:
    payload: dict[str, Any] = json.loads((DATA / f"file_consent_{action}.json").read_text())
    sender = payload["from"]
    sender["id"] = f"29:{actor.user_id}"
    sender["aadObjectId"] = actor.user_id
    if actor.name == "external":
        sender["tenantId"] = actor.tenant_id
    return payload


@pytest.mark.parametrize("action", ("accept", "decline"))
@pytest.mark.parametrize("requester", PERSONAS[:3], ids=lambda persona: persona.name)
async def test_file_consent_persona_matrix(
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
    action: Literal["accept", "decline"],
    requester: Persona,
) -> None:
    """Mocked permission tests let each requester decide their own offer."""
    monkeypatch.setattr(output_delivery, "_POLL_DELAYS_S", (0.0,))
    uploads: list[httpx.Request] = []
    deletes: list[str] = []
    listing = file_meta(
        id="file_1",
        created_at=datetime(2026, 9, 1, tzinfo=UTC),
        filename="file_example.txt",
        size_bytes=4,
    )
    router = MARouter()
    router.add(
        "GET", r"/v1/files$", lambda _r, _m: list_response([listing.model_dump(mode="json")])
    )
    router.add(
        "GET", r"/v1/files/([^/]+)/content", lambda _r, _m: httpx.Response(200, content=b"text")
    )

    def remove(_request: httpx.Request, match: re.Match[str]) -> httpx.Response:
        deletes.append(match.group(1))
        return httpx.Response(200, json={"id": match.group(1), "type": "file_deleted"})

    def upload(request: httpx.Request) -> httpx.Response:
        uploads.append(request)
        return httpx.Response(201, json={"id": "item-1"})

    router.add("DELETE", r"/v1/files/([^/]+)", remove)
    fake = PersonaTeamsApiFake(active=requester)
    graph = OwnerGraphFake()
    settings = build_teams_runtime(db_session_factory).settings.teams
    assert settings is not None
    settings = settings.model_copy(update={"admin_team_id": ADMIN_TEAM})
    runtime = build_teams_runtime(
        db_session_factory,
        teams=settings,
        anthropic=build_fake_anthropic(router.dispatch),
        http_client=httpx.AsyncClient(
            transport=httpx.MockTransport(
                lambda request: upload(request) if request.method == "PUT" else graph(request)
            )
        ),
    )
    async with running_service(runtime, fake) as service:
        await service.turns.outputs.sweep(
            make_inbound(user=requester.user_id),
            AnthropicOutputRuntime(
                runtime.anthropic,
                "sesn_1",
                scope=Scope.legacy_host_authorized(call_site="teams_tests"),
            ),
        )
        offer = next(
            request.body for request in fake.activity_requests if request.body.get("attachments")
        )
        attachment: Any = offer["attachments"]
        stranger = PERSONAS[1] if requester.name == "admin" else PERSONAS[0]
        wrong = _payload(action, stranger)
        wrong["value"]["context"] = attachment[0]["content"][f"{action}Context"]
        await post_activity(service, wrong)
        await finish_turns(service.turns)
        assert uploads == [] and deletes == [], wrong
        assert any(
            "expired" in json.dumps(request.body).lower() for request in fake.activity_requests
        )
        click = _payload(action, requester)
        click["value"]["context"] = wrong["value"]["context"]
        await post_activity(service, click)
        await finish_turns(service.turns)
    assert deletes == ["file_1"]
    assert len(uploads) == (1 if action == "accept" else 0)


class _SavedFiles:
    """A self-hosted session's saved files, through the neutral artifacts port."""

    def __init__(self) -> None:
        self.deleted: list[str] = []

    async def list(self, scope: Any, session: Any, *, page: Any) -> Any:
        from types import SimpleNamespace

        saved = SimpleNamespace(
            ref=SimpleNamespace(id="out_1"),
            filename="file_example.txt",
            media_type="text/plain",
            size_bytes=4,
            max_download_bytes=None,
        )
        return SimpleNamespace(
            data=[] if self.deleted else [saved],
            has_more=False,
            skipped_entries=(),
            truncated=False,
        )

    async def download(self, scope: Any, ref: Any) -> AsyncIterator[bytes]:
        yield b"text"

    async def delete(self, scope: Any, ref: Any, *, key: str) -> None:
        self.deleted.append(ref.id)


async def test_a_selfhosted_file_in_a_personal_chat_is_offered_then_uploaded_on_accept(
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A self-hosted session's saved file takes the 1:1 consent path a Claude file takes."""
    from daimon.core.output_runtime import ArtifactOutputRuntime
    from mux.contracts.ids import ResourceRef

    monkeypatch.setattr(output_delivery, "_POLL_DELAYS_S", (0.0,))
    uploads: list[httpx.Request] = []
    requester = PERSONAS[0]
    fake = PersonaTeamsApiFake(active=requester)
    graph = OwnerGraphFake()

    def upload(request: httpx.Request) -> httpx.Response:
        uploads.append(request)
        return httpx.Response(201, json={"id": "item-1"})

    runtime = build_teams_runtime(
        db_session_factory,
        http_client=httpx.AsyncClient(
            transport=httpx.MockTransport(
                lambda request: upload(request) if request.method == "PUT" else graph(request)
            )
        ),
    )
    saved = _SavedFiles()
    run = ResourceRef(provider="selfhosted", kind="session", id="sh_1", account_scope_id="t")
    async with running_service(runtime, fake) as service:
        await service.turns.outputs.sweep(
            make_inbound(user=requester.user_id),
            ArtifactOutputRuntime(
                saved,  # type: ignore[arg-type]
                run,
                scope=Scope.legacy_host_authorized(call_site="teams_tests"),
            ),
        )
        offer = next(
            request.body for request in fake.activity_requests if request.body.get("attachments")
        )
        card: Any = offer["attachments"][0]
        assert card["name"] == "file_example.txt", "offered in the 1:1 chat"
        assert saved.deleted == [], "kept until the person answers"
        click = _payload("accept", requester)
        click["value"]["context"] = card["content"]["acceptContext"]
        await post_activity(service, click)
        await finish_turns(service.turns)
    assert saved.deleted == ["out_1"]
    assert [request.content for request in uploads] == [b"text"]
