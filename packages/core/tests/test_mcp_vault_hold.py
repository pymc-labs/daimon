"""A held turn's Daimon credential: minted bound to its channel, vaulted on its own.

Transport-level fakes (httpx.MockTransport), as in `test_mcp_vault`.
"""

from __future__ import annotations

import datetime as dt
import json
import uuid
from dataclasses import replace
from typing import Any

import httpx
import jwt as pyjwt
import pytest
from anthropic import AsyncAnthropic
from daimon.core.connector_relay import relay_url as connector_url
from daimon.core.lead_intake_execution import (
    WorkflowExecution,
    current_intake_execution,
    execution_metadata,
)
from daimon.core.mcp_auth import ISOLATED_CLAIM, mint_chat_mcp_token
from daimon.core.mcp_hold import (
    HOLD_CLAIM,
    hold_claim,
    hold_from_metadata,
    hold_key,
    hold_metadata_value,
    hold_vault_suffix,
    parse_hold_claim,
)
from daimon.core.mcp_server_url import session_mcp_url
from daimon.core.mcp_vault import (
    HOLD_METADATA_KEY,
    ISOLATED_METADATA_KEY,
    SEAL_METADATA_KEY,
    chat_mcp_credential,
    ensure_agent_mcp_vault,
    promote_receiver_session_credentials,
    refresh_mounted_mcp_vaults,
)
from daimon.core.session_seal import (
    SEAL_CLAIM,
    format_seal_ids,
    parse_seal_claim,
)
from daimon.core.stores.lead_intake import routine_execution
from daimon.core.stores.mcp_tokens import get_mcp_token
from daimon.core.stores.routines import get_routine
from daimon.core.turn_hold import TurnHold
from daimon.testing.builders import new_routine, set_routine_private
from daimon.testing.factories import make_account, make_tenant
from mux.contracts.ids import Scope
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

SECRET = b"a" * 32
URL = "https://mcp.example.com/mcp"
NOW = dt.datetime(2026, 4, 24, tzinfo=dt.UTC)
HOLD = TurnHold(platform="slack", channel_id="C-SYN-1", client=True)
OTHER_HOLD = TurnHold(platform="slack", channel_id="C-SYN-2", client=True)


async def _account(factory: async_sessionmaker[AsyncSession]) -> uuid.UUID:
    async with factory() as db, db.begin():
        tenant = await make_tenant(db, platform="slack")
        account = await make_account(db, tenant=tenant)
    return account.id


def _client(handler: Any) -> AsyncAnthropic:
    return AsyncAnthropic(
        api_key="sk-test", http_client=httpx.AsyncClient(transport=httpx.MockTransport(handler))
    )


def _vault(vault_id: str, name: str) -> dict[str, Any]:
    return {
        "id": vault_id,
        "type": "vault",
        "display_name": name,
        "metadata": None,
        "archived_at": None,
        "created_at": "2026-04-01T00:00:00Z",
    }


def _credential(vault_id: str, metadata: dict[str, str], url: str = URL) -> dict[str, Any]:
    return {
        "id": "vcrd_1",
        "type": "vault_credential",
        "vault_id": vault_id,
        "metadata": metadata,
        "created_at": "2026-04-01T00:00:00Z",
        "updated_at": "2026-04-01T00:00:00Z",
        "auth": {"type": "static_bearer", "mcp_server_url": url},
    }


def test_hold_claim_round_trips_and_rejects_other_shapes() -> None:
    assert parse_hold_claim({"platform": "slack", "channel_id": "C1", "client": False}) == (
        TurnHold(platform="slack", channel_id="C1", client=False)
    )
    for bad in (
        None,
        "slack",
        {"platform": "slack", "channel_id": "C1"},
        {"platform": "slack", "channel_id": "C1", "client": "yes"},
        {"platform": "slack", "channel_id": "", "client": True},
        {"platform": "slack", "channel_id": "C1", "client": True, "extra": 1},
    ):
        with pytest.raises(ValueError):
            parse_hold_claim(bad)
    relay = TurnHold(platform="slack", channel_id="C1", client=False, relay=True)
    assert parse_hold_claim(hold_claim(relay)) == relay
    assert hold_key(relay) != hold_key(replace(relay, relay=False))
    assert "relay" not in hold_claim(replace(relay, relay=False))
    with pytest.raises(ValueError):
        parse_hold_claim({**hold_claim(relay), "relay": False})
    assert hold_from_metadata(hold_metadata_value(HOLD)) == HOLD
    assert hold_from_metadata(None) is None
    with pytest.raises(ValueError):
        hold_from_metadata("not json at all")


def test_hold_names_tell_holds_apart() -> None:
    member = TurnHold(platform="slack", channel_id="C-SYN-1", client=False)
    suffixes = {hold_vault_suffix(h) for h in (HOLD, OTHER_HOLD, member)}
    assert len(suffixes) == 3
    assert hold_key(None) is None
    assert hold_key(HOLD) != hold_key(member)


async def test_held_chat_token_records_channel_on_row_and_signs_claim(
    db_session: AsyncSession,
) -> None:
    tenant = await make_tenant(db_session, platform="slack")
    account = await make_account(db_session, tenant=tenant)
    token, jti, _ = await mint_chat_mcp_token(
        db_session,
        account_id=account.id,
        agent_id=uuid.uuid4(),
        secret=SECRET,
        now=NOW,
        hold=HOLD,
    )
    row = await get_mcp_token(db_session, jti=jti)
    claims = pyjwt.decode(token, SECRET, algorithms=["HS256"], options={"verify_exp": False})

    assert row is not None
    assert (row.platform, row.channel_id) == ("slack", "C-SYN-1")
    assert claims[HOLD_CLAIM] == {"platform": "slack", "channel_id": "C-SYN-1", "client": True}


async def test_unheld_chat_token_is_unchanged(db_session: AsyncSession) -> None:
    tenant = await make_tenant(db_session, platform="slack")
    account = await make_account(db_session, tenant=tenant)
    token, jti, _ = await mint_chat_mcp_token(
        db_session, account_id=account.id, agent_id=uuid.uuid4(), secret=SECRET, now=NOW
    )
    row = await get_mcp_token(db_session, jti=jti)
    claims = pyjwt.decode(token, SECRET, algorithms=["HS256"], options={"verify_exp": False})

    assert row is not None
    assert (row.platform, row.channel_id) == (None, None)
    assert HOLD_CLAIM not in claims


async def test_held_and_unheld_turns_get_different_vaults(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    account_id = await _account(db_session_factory)
    agent_id = uuid.uuid4()
    created: list[str] = []

    def handler(req: httpx.Request) -> httpx.Response:
        if req.method == "GET" and req.url.path == "/v1/vaults":
            return httpx.Response(200, json={"data": [], "has_more": False})
        if req.method == "POST" and req.url.path == "/v1/vaults":
            name = json.loads(req.content)["display_name"]
            created.append(name)
            return httpx.Response(200, json=_vault(f"vlt_{len(created)}", name))
        if req.method == "POST" and req.url.path.endswith("/credentials"):
            return httpx.Response(200, json=_credential("vlt", {}))
        raise AssertionError(f"unexpected call: {req.method} {req.url}")

    client = _client(handler)
    for hold in (None, HOLD, OTHER_HOLD):
        await ensure_agent_mcp_vault(
            client,
            account_id=account_id,
            agent_id=agent_id,
            jwt_secret=SECRET,
            public_url=URL,
            now=NOW,
            session_factory=db_session_factory,
            hold=hold,
        )

    ordinary = f"daimon-mcp:{account_id}:{agent_id}"
    assert created[0] == ordinary
    assert created[1] == ordinary + hold_vault_suffix(HOLD)
    assert created[2] == ordinary + hold_vault_suffix(OTHER_HOLD)
    assert len(set(created)) == 3


async def _warm_held_metadata(
    factory: async_sessionmaker[AsyncSession],
    account_id: uuid.UUID,
    agent_id: uuid.UUID,
    hold: TurnHold | None,
    *,
    isolated: bool = False,
) -> dict[str, str]:
    async with factory() as db, db.begin():
        payload = await chat_mcp_credential(
            db,
            account_id=account_id,
            agent_id=agent_id,
            jwt_secret=SECRET,
            public_url=URL,
            now=NOW,
            hold=hold,
            isolated=isolated,
        )
    return payload["metadata"]


def _warm_handler(name: str, metadata: dict[str, str], posts: list[dict[str, Any]]) -> Any:
    def handler(req: httpx.Request) -> httpx.Response:
        if req.method == "GET" and req.url.path == "/v1/vaults":
            return httpx.Response(200, json={"data": [_vault("vlt_w", name)], "has_more": False})
        if req.method == "GET" and req.url.path == "/v1/vaults/vlt_w/credentials":
            return httpx.Response(
                200, json={"data": [_credential("vlt_w", metadata)], "has_more": False}
            )
        if req.method == "POST" and req.url.path == "/v1/vaults/vlt_w/credentials/vcrd_1":
            body = json.loads(req.content)
            posts.append(body)
            merged = {
                key: value
                for key, value in {**metadata, **body.get("metadata", {})}.items()
                if value is not None
            }
            metadata.clear()
            metadata.update(merged)
            return httpx.Response(200, json=_credential("vlt_w", metadata))
        raise AssertionError(f"unexpected call: {req.method} {req.url}")

    return handler


async def test_warm_held_vault_with_same_hold_is_not_reminted(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    account_id, agent_id = await _account(db_session_factory), uuid.uuid4()
    metadata = await _warm_held_metadata(db_session_factory, account_id, agent_id, HOLD)
    posts: list[dict[str, Any]] = []
    name = f"daimon-mcp:{account_id}:{agent_id}{hold_vault_suffix(HOLD)}"

    await ensure_agent_mcp_vault(
        _client(_warm_handler(name, metadata, posts)),
        account_id=account_id,
        agent_id=agent_id,
        jwt_secret=SECRET,
        public_url=URL,
        now=NOW,
        session_factory=db_session_factory,
        hold=HOLD,
    )

    assert posts == []


async def test_warm_vault_whose_hold_differs_is_reminted_with_the_new_hold(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    account_id, agent_id = await _account(db_session_factory), uuid.uuid4()
    # A vault that carries OTHER_HOLD sits under HOLD's name (a name collision).
    metadata = await _warm_held_metadata(db_session_factory, account_id, agent_id, OTHER_HOLD)
    posts: list[dict[str, Any]] = []
    name = f"daimon-mcp:{account_id}:{agent_id}{hold_vault_suffix(HOLD)}"

    await ensure_agent_mcp_vault(
        _client(_warm_handler(name, metadata, posts)),
        account_id=account_id,
        agent_id=agent_id,
        jwt_secret=SECRET,
        public_url=URL,
        now=NOW,
        session_factory=db_session_factory,
        hold=HOLD,
    )

    assert len(posts) == 1
    assert posts[0]["metadata"][HOLD_METADATA_KEY] == hold_metadata_value(HOLD)
    claims = pyjwt.decode(
        posts[0]["auth"]["token"], SECRET, algorithms=["HS256"], options={"verify_exp": False}
    )
    assert claims[HOLD_CLAIM]["channel_id"] == "C-SYN-1"


async def test_unheld_vault_holding_a_hold_is_reminted_unheld(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    account_id, agent_id = await _account(db_session_factory), uuid.uuid4()
    metadata = await _warm_held_metadata(db_session_factory, account_id, agent_id, HOLD)
    posts: list[dict[str, Any]] = []

    await ensure_agent_mcp_vault(
        _client(_warm_handler(f"daimon-mcp:{account_id}:{agent_id}", metadata, posts)),
        account_id=account_id,
        agent_id=agent_id,
        jwt_secret=SECRET,
        public_url=URL,
        now=NOW,
        session_factory=db_session_factory,
    )

    assert len(posts) == 1
    assert {key for key, value in posts[0]["metadata"].items() if value is None} == {
        HOLD_METADATA_KEY
    }
    assert HOLD_METADATA_KEY not in metadata


async def test_refreshing_a_mounted_held_vault_keeps_its_hold(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    account_id, agent_id = await _account(db_session_factory), uuid.uuid4()
    metadata = await _warm_held_metadata(
        db_session_factory, account_id, agent_id, HOLD, isolated=True
    )
    # Stale: expires inside the refresh margin, so the refresh must re-mint.
    later = NOW + dt.timedelta(minutes=55)
    posts: list[dict[str, Any]] = []

    await refresh_mounted_mcp_vaults(
        _client(_warm_handler("unused", metadata, posts)),
        vault_ids=["vlt_w"],
        account_id=account_id,
        agent_id=agent_id,
        jwt_secret=SECRET,
        public_url=URL,
        now=later,
        session_factory=db_session_factory,
        scope=Scope.legacy_host_authorized(call_site="test_mcp_vault_hold"),
    )

    assert len(posts) == 1
    assert posts[0]["metadata"][HOLD_METADATA_KEY] == hold_metadata_value(HOLD)
    claims = pyjwt.decode(
        posts[0]["auth"]["token"], SECRET, algorithms=["HS256"], options={"verify_exp": False}
    )
    assert claims[HOLD_CLAIM] == {"platform": "slack", "channel_id": "C-SYN-1", "client": True}
    assert claims[ISOLATED_CLAIM] is True, "nor does an isolated agent's credential lose its mark"
    assert ISOLATED_METADATA_KEY in posts[0]["metadata"]


async def test_refreshing_a_mounted_unheld_vault_for_a_held_turn_mints_the_hold(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """A reused session whose vault was minted without the hold never keeps it."""
    account_id, agent_id = await _account(db_session_factory), uuid.uuid4()
    metadata = await _warm_held_metadata(db_session_factory, account_id, agent_id, None)
    posts: list[dict[str, Any]] = []

    await refresh_mounted_mcp_vaults(
        _client(_warm_handler("unused", metadata, posts)),
        vault_ids=["vlt_w"],
        account_id=account_id,
        agent_id=agent_id,
        jwt_secret=SECRET,
        public_url=URL,
        now=NOW,
        session_factory=db_session_factory,
        scope=Scope.legacy_host_authorized(call_site="test_mcp_vault_hold"),
        hold=HOLD,
    )

    assert len(posts) == 1
    assert posts[0]["metadata"][HOLD_METADATA_KEY] == hold_metadata_value(HOLD)
    claims = pyjwt.decode(
        posts[0]["auth"]["token"], SECRET, algorithms=["HS256"], options={"verify_exp": False}
    )
    assert claims[HOLD_CLAIM]["channel_id"] == "C-SYN-1"


SEALS = frozenset({"C-SYN-1", "T-SYN-9"})
SESSION = "5f0c1c1e-3b7a-4b0e-9a55-0d6a1d2e7c11"
SESSION_URL = session_mcp_url(URL, SESSION)


async def _sealed_metadata(
    factory: async_sessionmaker[AsyncSession],
    account_id: uuid.UUID,
    agent_id: uuid.UUID,
    seals: frozenset[str],
) -> dict[str, str]:
    async with factory() as db, db.begin():
        payload = await chat_mcp_credential(
            db,
            account_id=account_id,
            agent_id=agent_id,
            jwt_secret=SECRET,
            public_url=SESSION_URL,
            now=NOW,
            chat_session_id=SESSION,
            seal_ids=seals,
        )
    return payload["metadata"]


def _warm_session_handler(name: str, metadata: dict[str, str], posts: list[dict[str, Any]]) -> Any:
    def handler(req: httpx.Request) -> httpx.Response:
        if req.method == "GET" and req.url.path == "/v1/vaults":
            return httpx.Response(200, json={"data": [_vault("vlt_w", name)], "has_more": False})
        if req.method == "GET" and req.url.path == "/v1/vaults/vlt_w/credentials":
            return httpx.Response(
                200,
                json={"data": [_credential("vlt_w", metadata, SESSION_URL)], "has_more": False},
            )
        if req.method == "POST" and req.url.path == "/v1/vaults/vlt_w/credentials/vcrd_1":
            posts.append(json.loads(req.content))
            return httpx.Response(200, json=_credential("vlt_w", {}, SESSION_URL))
        raise AssertionError(f"unexpected call: {req.method} {req.url}")

    return handler


async def test_seals_go_into_the_session_credential_and_not_the_ordinary_vault(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """An unattended run into a room signs that room's seals (`SEAL_CLAIM`) into the
    session-specific credential, the one its `daimon-mcp` server uses. The ordinary vault
    is the same vault as without seals and signs none, so personal grants stay in it."""
    account_id, agent_id = await _account(db_session_factory), uuid.uuid4()
    created: list[str] = []
    stored: list[tuple[str, dict[str, Any]]] = []

    def handler(req: httpx.Request) -> httpx.Response:
        if req.method == "GET" and req.url.path == "/v1/vaults":
            return httpx.Response(200, json={"data": [], "has_more": False})
        if req.method == "POST" and req.url.path == "/v1/vaults":
            created.append(json.loads(req.content)["display_name"])
            return httpx.Response(200, json=_vault(f"vlt_{len(created)}", created[-1]))
        if req.method == "POST" and req.url.path.endswith("/credentials"):
            body = json.loads(req.content)
            stored.append((created[-1], body))
            return httpx.Response(200, json=_credential("vlt", {}))
        raise AssertionError(f"unexpected call: {req.method} {req.url}")

    client = _client(handler)
    common: dict[str, Any] = {
        "account_id": account_id,
        "agent_id": agent_id,
        "jwt_secret": SECRET,
        "now": NOW,
        "session_factory": db_session_factory,
    }
    await ensure_agent_mcp_vault(client, public_url=URL, **common)
    await ensure_agent_mcp_vault(
        client, public_url=SESSION_URL, chat_session_id=SESSION, seal_ids=SEALS, **common
    )

    ordinary = f"daimon-mcp:{account_id}:{agent_id}"
    assert created == [ordinary, f"{ordinary}:session:{SESSION}"], "both vaults, ordinary unchanged"
    claims = {
        name: pyjwt.decode(
            body["auth"]["token"], SECRET, algorithms=["HS256"], options={"verify_exp": False}
        )
        for name, body in stored
    }
    assert SEAL_CLAIM not in claims[ordinary], "the ordinary vault signs no seals"
    assert SEAL_METADATA_KEY not in stored[0][1]["metadata"]
    assert parse_seal_claim(claims[created[1]][SEAL_CLAIM]) == SEALS
    assert stored[1][1]["auth"]["mcp_server_url"] == SESSION_URL
    assert stored[1][1]["metadata"][SEAL_METADATA_KEY] == format_seal_ids(SEALS)


async def test_a_warm_sealed_session_credential_is_kept_and_one_holding_other_seals_is_reminted(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    account_id, agent_id = await _account(db_session_factory), uuid.uuid4()
    metadata = await _sealed_metadata(db_session_factory, account_id, agent_id, SEALS)
    other = frozenset({"C-SYN-2"})
    posts: list[dict[str, Any]] = []
    name = f"daimon-mcp:{account_id}:{agent_id}:session:{SESSION}"

    for seals in (SEALS, other):
        await ensure_agent_mcp_vault(
            _client(_warm_session_handler(name, metadata, posts)),
            account_id=account_id,
            agent_id=agent_id,
            jwt_secret=SECRET,
            public_url=SESSION_URL,
            now=NOW,
            session_factory=db_session_factory,
            chat_session_id=SESSION,
            seal_ids=seals,
        )
        if seals == SEALS:
            assert posts == [], "a fresh credential with the same seals is not rewritten"

    assert len(posts) == 1, "a credential holding other seals is minted again"
    assert posts[0]["metadata"][SEAL_METADATA_KEY] == "C-SYN-2"


async def test_refreshing_a_mounted_session_credential_keeps_its_seals(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """The refresh a reused or long run gets finds the session credential by its session
    URL and re-signs the seals it records (`SEAL_METADATA_KEY`), never dropping them."""
    account_id, agent_id = await _account(db_session_factory), uuid.uuid4()
    metadata = await _sealed_metadata(db_session_factory, account_id, agent_id, SEALS)
    posts: list[dict[str, Any]] = []

    await refresh_mounted_mcp_vaults(
        _client(_warm_session_handler("unused", metadata, posts)),
        vault_ids=["vlt_w"],
        account_id=account_id,
        agent_id=agent_id,
        jwt_secret=SECRET,
        public_url=URL,
        now=NOW + dt.timedelta(minutes=55),
        session_factory=db_session_factory,
        scope=Scope.legacy_host_authorized(call_site="test_mcp_vault_hold"),
    )

    assert len(posts) == 1
    claims = pyjwt.decode(
        posts[0]["auth"]["token"], SECRET, algorithms=["HS256"], options={"verify_exp": False}
    )
    assert parse_seal_claim(claims[SEAL_CLAIM]) == SEALS, "a refresh never drops the seals"
    assert posts[0]["metadata"][SEAL_METADATA_KEY] == format_seal_ids(SEALS)


@pytest.mark.parametrize("started_private", [True, False, None], ids=["private", "shared", "older"])
async def test_a_routine_start_kind_survives_vault_restore_outside_its_fire(
    db_session_factory: async_sessionmaker[AsyncSession], started_private: bool | None
) -> None:
    async with db_session_factory() as db, db.begin():
        tenant = await make_tenant(db, platform="discord")
        account = await make_account(db, tenant=tenant)
        routine = await new_routine(
            db, tenant, created_by_user_id="42", destination_kind="dm", destination_id="42"
        )
        if started_private is True:
            await set_routine_private(db, routine.id)
        captured = await get_routine(db, routine.id, tenant_id=tenant.id)
        assert captured is not None and captured.private is bool(started_private)
    agent_id = uuid.uuid4()
    async with routine_execution(
        db_session_factory,
        tenant.id,
        routine.id,
        lifetime_s=3600,
        started_private=bool(started_private),
    ):
        grant = current_intake_execution.get()
        assert grant is not None
        async with db_session_factory() as db, db.begin():
            payload = await chat_mcp_credential(
                db,
                account_id=account.id,
                agent_id=agent_id,
                jwt_secret=SECRET,
                public_url=SESSION_URL,
                now=NOW,
                chat_session_id=SESSION,
                routine_execution=grant,
            )
    metadata = dict(payload["metadata"])
    if started_private is None:
        metadata.pop("daimon_routine_started_private", None)
    assert metadata.get("daimon_routine_started_private") == (
        None if started_private is None else "private" if started_private else "shared"
    )
    posts: list[dict[str, Any]] = []
    await refresh_mounted_mcp_vaults(
        _client(_warm_session_handler("unused", metadata, posts)),
        vault_ids=["vlt_w"],
        account_id=account.id,
        agent_id=agent_id,
        jwt_secret=SECRET,
        public_url=URL,
        now=NOW + dt.timedelta(minutes=55),
        session_factory=db_session_factory,
        scope=Scope.legacy_host_authorized(call_site="test_mcp_vault_hold"),
    )
    assert len(posts) == 1
    claims = pyjwt.decode(
        posts[0]["auth"]["token"], SECRET, algorithms=["HS256"], options={"verify_exp": False}
    )
    assert claims.get("routine_started_private") is started_private


@pytest.mark.parametrize("saved_kind", ["shared", None], ids=["disagrees", "older metadata"])
async def test_a_vault_refresh_checks_the_routine_kind_its_caller_started_with(
    db_session_factory: async_sessionmaker[AsyncSession], saved_kind: str | None
) -> None:
    async with db_session_factory() as db, db.begin():
        tenant = await make_tenant(db, platform="discord")
        account = await make_account(db, tenant=tenant)
        routine = await new_routine(
            db, tenant, created_by_user_id="42", destination_kind="dm", destination_id="42"
        )
        await set_routine_private(db, routine.id)
    agent_id = uuid.uuid4()
    posts: list[dict[str, Any]] = []
    async with routine_execution(
        db_session_factory, tenant.id, routine.id, lifetime_s=3600, started_private=True
    ):
        grant = current_intake_execution.get()
        assert grant is not None
        async with db_session_factory() as db, db.begin():
            payload = await chat_mcp_credential(
                db,
                account_id=account.id,
                agent_id=agent_id,
                jwt_secret=SECRET,
                public_url=SESSION_URL,
                now=NOW,
                chat_session_id=SESSION,
                routine_execution=grant,
            )
        metadata = dict(payload["metadata"])
        if saved_kind is None:
            del metadata["daimon_routine_started_private"]
        else:
            metadata["daimon_routine_started_private"] = saved_kind
        name = f"daimon-mcp:{account.id}:{agent_id}:session:{SESSION}"
        refresh = ensure_agent_mcp_vault(
            _client(_warm_session_handler(name, metadata, posts)),
            account_id=account.id,
            agent_id=agent_id,
            jwt_secret=SECRET,
            public_url=SESSION_URL,
            now=NOW + dt.timedelta(minutes=55),
            session_factory=db_session_factory,
            chat_session_id=SESSION,
        )
        if saved_kind is not None:
            with pytest.raises(ValueError, match="routine_execution_grant_mismatch"):
                await refresh
            assert posts == []
        else:
            await refresh
            assert len(posts) == 1
            claims = pyjwt.decode(
                posts[0]["auth"]["token"],
                SECRET,
                algorithms=["HS256"],
                options={"verify_exp": False},
            )
            assert "routine_started_private" not in claims


@pytest.mark.parametrize(
    "case", ["disagrees", "workflow", "older"], ids=["kinds", "workflow", "older metadata"]
)
async def test_promoted_receivers_check_start_kind(
    db_session_factory: async_sessionmaker[AsyncSession], case: str
) -> None:
    account_id, agent_id = await _account(db_session_factory), uuid.uuid4()
    grant = (uuid.uuid4(), uuid.uuid4())
    receivers = {name: connector_url(URL, name) for name in ("one", "two")}
    metadata = [
        {
            **execution_metadata(
                WorkflowExecution(*grant) if case == "workflow" else grant,
                started_private=True,
            ),
            "daimon_chat_session": SESSION,
            "daimon_chat_identity": str(agent_id),
            "daimon_receiver_name": name,
            "daimon_routine_started_private": "private" if index == 0 else "shared",
        }
        for index, name in enumerate(receivers)
    ]
    if case == "older":
        del metadata[0]["daimon_routine_started_private"]
        metadata[1]["daimon_routine_started_private"] = "private"
    posts: list[dict[str, Any]] = []

    def handler(req: httpx.Request) -> httpx.Response:
        if req.method == "GET" and req.url.path == "/v1/vaults/vlt_w/credentials":
            return httpx.Response(
                200,
                json={
                    "data": [
                        _credential("vlt_w", saved, receivers[name])
                        for saved, name in zip(metadata, receivers, strict=True)
                    ],
                    "has_more": False,
                },
            )
        if req.method == "POST" and req.url.path == "/v1/vaults/vlt_w/credentials":
            posts.append(json.loads(req.content))
            return httpx.Response(200, json=_credential("vlt_w", {}, SESSION_URL))
        if req.method == "POST" and req.url.path == "/v1/vaults/vlt_w/credentials/vcrd_1":
            return httpx.Response(200, json=_credential("vlt_w", {}, SESSION_URL))
        raise AssertionError(f"unexpected call: {req.method} {req.url}")

    async def promote() -> None:
        await promote_receiver_session_credentials(
            _client(handler),
            vault_id="vlt_w",
            account_id=account_id,
            agent_id=agent_id,
            jwt_secret=SECRET,
            public_url=URL,
            grant=SESSION,
            receivers=receivers,
            now=NOW,
            session_factory=db_session_factory,
            scope=Scope.legacy_host_authorized(call_site="test_mcp_vault_hold"),
            hold=None,
        )

    if case == "older":
        await promote()
        assert len(posts) == 1
        claims = pyjwt.decode(
            posts[0]["auth"]["token"],
            SECRET,
            algorithms=["HS256"],
            options={"verify_exp": False},
        )
        assert "routine_started_private" not in claims
    else:
        with pytest.raises(
            ValueError,
            match="workflow credential has routine start kind"
            if case == "workflow"
            else "routine_execution_grant_mismatch",
        ):
            await promote()
        assert posts == []
