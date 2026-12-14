"""The meetings webhook route checks a delivery before it reads it, records which meeting
changed once per delivery, and answers 404 where it is not set up."""

# pyright: reportPrivateUsage=false

from __future__ import annotations

import base64
import hashlib
import hmac
import json
import uuid
from collections.abc import AsyncIterator, Callable
from types import SimpleNamespace
from typing import Any, cast

import httpx
import pytest
import structlog.testing
from daimon.adapters.mcp import staged
from daimon.adapters.mcp.runtime import McpRuntime
from daimon.adapters.mcp.tools import history
from daimon.adapters.mcp.tools.history import meetings_webhook
from daimon.core import recorder_handover
from daimon.core.key_home import NoKey, SavedKey
from daimon.core.stores import space_keys
from daimon.core.stores.domain import FeatureTarget
from daimon.core.stores.feature_values import set_feature_value
from daimon.testing.factories import make_tenant
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker
from starlette.applications import Starlette
from starlette.testclient import TestClient

NOW = 1_000_000
KEY = b"synthetic-signing-key-0123456789"
SECRET = "whsec_" + base64.b64encode(KEY).decode()
WORKSPACE = uuid.uuid4()
OTHER = uuid.uuid4()
OTHER_KEY = b"another-workspace-signing-key-01"
OTHER_SECRET = "whsec_" + base64.b64encode(OTHER_KEY).decode()
EVENT = {"type": "meeting.transcript.created", "videoId": "meeting-1"}


class _Session:
    def __init__(self, commits: list[str]) -> None:
        self.commits = commits

    async def commit(self) -> None:
        self.commits.append("commit")


class _Factory:
    def __init__(self) -> None:
        self.commits: list[str] = []

    def __call__(self) -> _Factory:
        return self

    async def __aenter__(self) -> _Session:
        return _Session(self.commits)

    async def __aexit__(self, *exc: object) -> None:
        return None


class _World:
    def __init__(self) -> None:
        self.noted: list[tuple[uuid.UUID, str, str]] = []
        self.arguments: list[tuple[str | None, frozenset[str]]] = []
        self.secrets: dict[uuid.UUID, Any] = {WORKSPACE: SECRET, OTHER: OTHER_SECRET}
        self.held: frozenset[str] | None = frozenset({"held-1"})
        self.seen: set[str] = set()
        self.calls = 0
        self.switch = True
        self.secret_reads = 0
        self.factory = _Factory()

    async def note(
        self,
        session: object,
        *,
        tenant_id: uuid.UUID,
        delivery_id: str,
        meeting_id: str,
        collection: str | None,
        held: frozenset[str],
    ) -> bool:
        self.calls += 1
        self.arguments.append((collection, held))
        if delivery_id in self.seen:
            return False
        self.seen.add(delivery_id)
        self.noted.append((tenant_id, delivery_id, meeting_id))
        return True


def _sign(delivery: str, stamp: int, body: bytes, key: bytes = KEY) -> str:
    signed = f"{delivery}.{stamp}.".encode() + body
    return "v1," + base64.b64encode(hmac.new(key, signed, hashlib.sha256).digest()).decode()


def _app(world: _World) -> TestClient:
    runtime = cast(McpRuntime, SimpleNamespace(session_factory=world.factory))
    app = Starlette()
    for route in history.routes(runtime):
        app.add_route(
            route.path, staged.gated(history.SWITCH, route, runtime), methods=list(route.methods)
        )
    return TestClient(app)


@pytest.fixture
def world(monkeypatch: pytest.MonkeyPatch) -> _World:
    w = _World()

    async def switch_on(session: object, tenant: uuid.UUID, switch: str) -> bool:
        return w.switch

    async def tenant(session: object, tenant_id: uuid.UUID) -> Any:
        return SimpleNamespace(id=tenant_id, platform="discord") if tenant_id in w.secrets else None

    async def saved(session: object, tenant_id: uuid.UUID, name: str) -> SavedKey | NoKey:
        assert name == "meetings"
        w.secret_reads += 1
        found = w.secrets[tenant_id]
        if isinstance(found, Exception):
            raise found
        if found is None:
            return NoKey()
        values = {} if found == "" else {"webhook_secret": found}
        return SavedKey(values, "shared", "v1")

    async def held(session: object, tenant_id: uuid.UUID) -> frozenset[str] | None:
        return w.held

    monkeypatch.setattr(staged, "switch_on", switch_on)
    monkeypatch.setattr(meetings_webhook, "switch_on", switch_on)
    monkeypatch.setattr(meetings_webhook, "get_tenant", tenant)
    monkeypatch.setattr(meetings_webhook, "copy_key", saved)
    monkeypatch.setattr(meetings_webhook, "held_collections", held)
    monkeypatch.setattr(meetings_webhook, "note_meeting_delivery", w.note)
    monkeypatch.setattr(meetings_webhook, "now", lambda: NOW)
    return w


def _post(
    client: TestClient,
    event: Any = EVENT,
    *,
    delivery: str = "msg_1",
    stamp: int = NOW,
    workspace: str | None = str(WORKSPACE),
    key: bytes = KEY,
    raw: bytes | None = None,
    headers: dict[str, str | None] | None = None,
) -> int:
    body = raw if raw is not None else json.dumps(event).encode()
    sent: dict[str, str | None] = {
        "svix-id": delivery,
        "svix-timestamp": str(stamp),
        "svix-signature": _sign(delivery, stamp, body, key),
        **(headers or {}),
    }
    present = {k: v for k, v in sent.items() if v is not None}
    url = "/webhooks/meetings" + (f"?workspace={workspace}" if workspace is not None else "")
    return client.post(url, content=body, headers=present).status_code


def test_a_genuine_delivery_records_once_and_a_replay_changes_nothing(world: _World) -> None:
    client = _app(world)
    assert _post(client) == 204
    assert world.noted == [(WORKSPACE, "msg_1", "meeting-1")]
    assert world.factory.commits == ["commit"]
    assert _post(client) == 204
    assert len(world.noted) == 1


@pytest.mark.parametrize("kind", sorted(meetings_webhook.EVENT_TYPES))
def test_every_accepted_event_records_the_meeting_in_either_place(world: _World, kind: str) -> None:
    client = _app(world)
    assert _post(client, {"type": kind, "videoId": "flat"}, delivery="a") == 204
    assert _post(client, {"type": kind, "data": {"videoId": "nested"}}, delivery="b") == 204
    assert [n[2] for n in world.noted] == ["flat", "nested"]


@pytest.mark.parametrize(
    "mutate",
    [
        pytest.param({"svix-signature": _sign("msg_1", NOW, b"{}")}, id="wrong signature"),
        pytest.param({"svix-signature": _sign("msg_1", NOW, b"{}", b"other-key")}, id="other key"),
        pytest.param({"svix-signature": "garbage"}, id="malformed signature"),
        pytest.param({"svix-signature": "v2,AAAA"}, id="other version"),
        pytest.param({"svix-id": None}, id="no id"),
        pytest.param({"svix-timestamp": None}, id="no timestamp"),
        pytest.param({"svix-signature": None}, id="no signature"),
        pytest.param({"svix-timestamp": "soon"}, id="malformed timestamp"),
    ],
)
def test_a_delivery_that_is_not_genuine_is_refused_and_records_nothing(
    world: _World, mutate: dict[str, Any]
) -> None:
    body = json.dumps(EVENT).encode()
    sent = {
        "svix-id": "msg_1",
        "svix-timestamp": str(NOW),
        "svix-signature": _sign("msg_1", NOW, body),
        **mutate,
    }
    client = _app(world)
    url = f"/webhooks/meetings?workspace={WORKSPACE}"
    response = client.post(
        url, content=body, headers={k: v for k, v in sent.items() if v is not None}
    )
    assert response.status_code == 401
    assert response.text == "Unauthorized"
    assert world.calls == 0


@pytest.mark.parametrize("skew", [-360, 360])
def test_a_delivery_outside_the_time_window_is_refused(world: _World, skew: int) -> None:
    assert _post(_app(world), stamp=NOW + skew) == 401
    assert world.calls == 0


def test_a_delivery_at_the_edge_of_the_window_is_accepted(world: _World) -> None:
    assert _post(_app(world), stamp=NOW - 299) == 204
    assert world.calls == 1


def test_a_signed_body_changed_in_flight_is_refused(world: _World) -> None:
    client = _app(world)
    signed = _sign("msg_1", NOW, json.dumps(EVENT).encode())
    status = _post(
        client,
        raw=json.dumps({**EVENT, "videoId": "other"}).encode(),
        headers={"svix-signature": signed},
    )
    assert status == 401
    assert world.calls == 0


def test_one_matching_entry_among_several_is_enough(world: _World) -> None:
    body = json.dumps(EVENT).encode()
    listed = f"v1,AAAA {_sign('msg_1', NOW, body)} v1,BBBB"
    assert _post(_app(world), headers={"svix-signature": listed}) == 204
    assert world.calls == 1


def _never(monkeypatch: pytest.MonkeyPatch) -> list[str]:
    reached: list[str] = []

    def verify(*args: object, **kwargs: object) -> bool:
        reached.append("verify")
        return True

    def loads(*args: object, **kwargs: object) -> object:
        reached.append("json")
        return {}

    monkeypatch.setattr(meetings_webhook, "_genuine", verify)
    monkeypatch.setattr(meetings_webhook.json, "loads", loads)
    return reached


def test_a_body_over_the_cap_is_refused_before_any_check_when_the_header_says_so(
    world: _World, monkeypatch: pytest.MonkeyPatch
) -> None:
    reached = _never(monkeypatch)
    client = _app(world)
    big = b"x" * (meetings_webhook.MAX_BODY + 1)
    response = client.post(f"/webhooks/meetings?workspace={WORKSPACE}", content=big)
    assert response.status_code == 413
    assert reached == []
    assert world.calls == 0


def test_a_body_over_the_cap_is_refused_when_the_header_understates_it(
    world: _World, monkeypatch: pytest.MonkeyPatch
) -> None:
    reached = _never(monkeypatch)
    client = _app(world)
    seen: list[int] = []

    def chunks() -> Any:
        for _ in range(8):
            seen.append(1)
            yield b"x" * (meetings_webhook.MAX_BODY // 4)

    response = client.post(
        f"/webhooks/meetings?workspace={WORKSPACE}",
        content=chunks(),
        headers={"content-length": "10"},
    )
    assert response.status_code == 413
    assert reached == []
    assert world.calls == 0


async def test_the_body_stops_being_read_once_it_passes_the_cap() -> None:
    pulled: list[int] = []

    async def stream() -> AsyncIterator[bytes]:
        for i in range(100):
            pulled.append(i)
            yield b"x" * (meetings_webhook.MAX_BODY // 2)

    request = SimpleNamespace(headers={}, stream=stream)
    with pytest.raises(Exception) as caught:
        await meetings_webhook.read_bounded(cast(Any, request))
    assert getattr(caught.value, "status_code", None) == 413
    assert len(pulled) == 3


def test_the_route_is_not_there_without_a_saved_secret_or_a_workspace_or_the_switch(
    world: _World,
) -> None:
    unknown = uuid.uuid4()
    world.secrets[OTHER] = None  # no recorder sign-in
    assert _post(_app(world), workspace=str(OTHER), key=OTHER_KEY) == 404
    world.secrets[OTHER] = ""  # a sign-in without a signing secret
    assert _post(_app(world), workspace=str(OTHER), key=OTHER_KEY) == 404
    assert _post(_app(world), workspace=str(unknown)) == 404
    assert _post(_app(world), workspace=None) == 404
    assert _post(_app(world), workspace="not-a-uuid") == 404
    world.switch = False
    assert _post(_app(world)) == 404
    assert world.calls == 0


def test_a_saved_secret_that_cannot_be_opened_answers_as_none_and_is_logged(
    world: _World,
) -> None:
    """A signing secret saved that can't be opened (a wrong encryption key setting) answers
    unsigned and signed deliveries exactly as no secret does, so no caller can tell the two
    apart; nothing is read or recorded, and the operator sees an error."""
    client = _app(world)
    unsigned = {"svix-signature": None}

    def answers() -> list[tuple[int, str, str | None]]:
        out: list[tuple[int, str, str | None]] = []
        for headers in (unsigned, {}):
            body = json.dumps(EVENT).encode()
            sent = {"svix-id": "msg_1", "svix-timestamp": str(NOW),
                    "svix-signature": _sign("msg_1", NOW, body), **headers}  # fmt: skip
            response = client.post(
                f"/webhooks/meetings?workspace={WORKSPACE}",
                content=body,
                headers={k: v for k, v in sent.items() if v is not None},
            )
            out.append((response.status_code, response.text, response.headers.get("content-type")))
        return out

    world.secrets[WORKSPACE] = None
    absent = answers()
    world.secrets[WORKSPACE] = space_keys.CopyKeyUnreadable("meetings")
    with structlog.testing.capture_logs() as logs:
        unreadable = answers()
    assert unreadable == absent and [a[0] for a in absent] == [404, 404]
    assert world.calls == 0 and world.noted == []
    assert [(e["event"], e["log_level"]) for e in logs] == [
        ("history.meetings_webhook_secret_unreadable", "error")
    ] * 2


def test_with_the_switch_off_every_delivery_is_404_before_the_secret_or_the_body(
    world: _World,
) -> None:
    """Off answers as if the route were not there: a bad signature and a body over the cap
    get 404, not 401 or 413, and neither the secret nor the body is read."""
    world.switch = False
    client = _app(world)
    assert _post(client, key=OTHER_KEY) == 404
    big = b"x" * (meetings_webhook.MAX_BODY + 1)
    assert _post(client, raw=big) == 404
    assert world.secret_reads == 0 and world.calls == 0


def test_a_delivery_signed_for_one_workspace_is_refused_for_another(world: _World) -> None:
    client = _app(world)
    assert _post(client, workspace=str(OTHER)) == 401  # signed with the first workspace's secret
    assert world.calls == 0
    assert _post(client, workspace=str(OTHER), key=OTHER_KEY) == 204
    assert world.noted == [(OTHER, "msg_1", "meeting-1")]


def test_the_collection_and_the_held_set_reach_the_store(world: _World) -> None:
    client = _app(world)
    assert _post(client, delivery="a") == 204
    assert _post(client, {**EVENT, "collectionId": "flat"}, delivery="b") == 204
    assert _post(client, {**EVENT, "data": {"collectionId": "nested"}}, delivery="c") == 204
    assert _post(client, {**EVENT, "collection_id": "ignored"}, delivery="d") == 204
    held = frozenset({"held-1"})
    assert world.arguments == [(None, held), ("flat", held), ("nested", held), (None, held)]


def test_held_collections_that_cannot_be_read_record_nothing(world: _World) -> None:
    world.held = None
    assert _post(_app(world), {**EVENT, "collectionId": "held-1"}) == 204
    assert world.calls == 0
    assert world.factory.commits == ["commit"]


@pytest.mark.parametrize(
    "event",
    [
        {"type": "meeting.deleted", "videoId": "m"},
        {"type": "meeting.transcript.created"},
        {"type": "meeting.transcript.created", "videoId": ""},
        {"type": "meeting.transcript.created", "videoId": 7},
        {"type": "meeting.transcript.created", "videoId": True},
        {"type": "meeting.transcript.created", "videoId": "m", "collectionId": True},
        {"type": "meeting.transcript.created", "videoId": "m", "collectionId": False},
        {"type": "meeting.transcript.created", "videoId": "m", "data": {"collectionId": True}},
        {"type": "meeting.transcript.created", "videoId": "m", "collectionId": ["held-1"]},
        ["not", "an", "object"],
    ],
)
def test_a_genuine_delivery_that_names_no_meeting_is_answered_and_records_nothing(
    world: _World, event: Any
) -> None:
    assert _post(_app(world), event) == 204
    assert world.calls == 0


def test_a_genuine_body_that_is_not_json_is_answered_and_records_nothing(world: _World) -> None:
    assert _post(_app(world), raw=b"\xff not json") == 204
    assert world.calls == 0


def test_nothing_secret_is_logged(world: _World) -> None:
    client = _app(world)
    body = json.dumps({**EVENT, "videoId": "meeting-secret-text"}).encode()
    signature = _sign("msg_log", NOW, body)
    with structlog.testing.capture_logs() as logs:
        assert _post(client, raw=body, delivery="msg_log") == 204
        assert (
            _post(client, raw=body, delivery="msg_log", headers={"svix-signature": "v1,bad"}) == 401
        )
    text = json.dumps(logs, default=str)
    for hidden in (SECRET, SECRET.removeprefix("whsec_"), signature, "meeting-secret-text"):
        assert hidden not in text
    assert [(r["event"], r["new"]) for r in logs] == [("meetings_webhook.noted", True)]


def test_the_pack_serves_the_route_at_its_path() -> None:
    runtime = cast(McpRuntime, SimpleNamespace())
    routes: Callable[..., Any] = history.routes
    assert [r.path for r in routes(runtime)] == ["/webhooks/meetings"]


async def test_the_secret_is_read_from_the_workspace_s_copy_key_only_while_on(
    sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    """Through the real store: the signing secret is the one the switch's hand-over saved
    with the workspace's recorder sign-in, and none is read while the switch is not On."""
    async with sessionmaker() as s:
        tenant = await make_tenant(s, workspace_id="w-meetings", id=uuid.uuid4())
        await s.commit()
    sign_in = {
        "access_token": "a",
        "refresh_token": "r",
        "client_id": "c",
        "token_url": "https://auth.bluedothq.com/token",
        "expires_at": "2026-12-01T09:00:00Z",
        "webhook_secret": SECRET,
    }
    async with httpx.AsyncClient(transport=httpx.MockTransport(lambda r: httpx.Response(500))) as h:
        file = recorder_handover.parse({"workspace": sign_in})
        said = await recorder_handover.hand_over(sessionmaker, tenant.id, file, h, dry_run=False)
    assert [r.outcome for r in said] == ["saved"]
    runtime = cast(McpRuntime, SimpleNamespace(session_factory=sessionmaker))
    assert await meetings_webhook._signing_secret(runtime, tenant.id) is None
    async with sessionmaker() as s:
        await set_feature_value(
            s,
            tenant_id=tenant.id,
            target=FeatureTarget("workspace"),
            key="history_search",
            value="on",
            set_by=None,
            surface="cli",
        )
        await s.commit()
    assert await meetings_webhook._signing_secret(runtime, tenant.id) == SECRET
    assert await meetings_webhook._signing_secret(runtime, uuid.uuid4()) is None
